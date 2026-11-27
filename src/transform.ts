/**
 * transform.ts — Transform Coveo Search API results into Stream API catalog documents
 *
 * Takes raw search results and transforms them into flat CatalogDocument objects
 * suitable for the Coveo Stream API. All metadata is placed at the top level
 * alongside documentId and title (no nested "metadata" key).
 *
 * Transformation is controlled by TransformConfig:
 * - fieldMapping:    { sourceField: targetField } — rename fields
 * - excludeFields:   [...] — fields to drop
 * - includeAllFields: true/false — if true, include all fields not in excludeFields
 * - documentIdField: which raw field to use as documentId (default: "documentId")
 * - titleField:      which raw/structural field to use as title (default: "title")
 * - staticFields:    { key: value } — constant fields added to every document
 */
import type { CatalogDocument, CoveoSearchResult, TransformConfig } from './types.js';

// Fields that are part of the Search API result structure (not raw metadata).
// These are handled specially and not forwarded as metadata.
const SEARCH_API_STRUCTURAL_FIELDS = new Set([
  'title',
  'uri',
  'printableUri',
  'clickUri',
  'uniqueId',
  'excerpt',
  'excerptHighlights',
  'firstSentences',
  'firstSentencesHighlights',
  'summary',
  'summaryHighlights',
  'titleHighlights',
  'flags',
  'hasHtmlVersion',
  'hasMobileHtmlVersion',
  'score',
  'percentScore',
  'rankingInfo',
  'isTopResult',
  'isRecommendation',
  'termsToHighlight',
  'phrasesToHighlight',
  'abHash',
  'index',
  'parentResult',
  'childResults',
  'totalNumberOfChildResults',
  'searchUid',
]);

// System fields that usually shouldn't be pushed to a new source
const DEFAULT_EXCLUDE_FIELDS = new Set([
  'sysconcepts',
  'sysindexeddate',
  'sysrowid',
  'syscollection',
  'syssource',
  'sysurihash',
  'syslanguage',
  'sysfiletype',
  'sysconnectortype',
  'syssite',
  'sysclickableuri',
  'sysprintableuri',
  'sysworkitemid',
  'sysparentid',
  'sysuri',
  'rowid',
  'urihash',
  'collection',
  'source',
  'indexeddate',
  'connectortype',
  'workitemid',
  'permanentid',
  // Push/Stream API reserved key names
  'orderingid',
  'fileid',
  'compressedbinarydata',
  'compressedbinarydatafileid',
  'fileextension',
  'parentid',
  'permissions',
]);

/**
 * Transform a single search result into a flat CatalogDocument for the Stream API.
 */
function transformDocument(
  searchResult: CoveoSearchResult,
  transformConfig: TransformConfig,
): CatalogDocument {
  const {
    fieldMapping = {},
    excludeFields = [],
    includeAllFields = true,
    documentIdField = 'documentId',
    titleField = 'title',
    staticFields = {},
  } = transformConfig;

  const excludeSet = new Set([
    ...DEFAULT_EXCLUDE_FIELDS,
    ...excludeFields.map((f) => f.toLowerCase()),
  ]);

  // Extract raw fields from the search result
  const raw = searchResult.raw || {};

  // Determine documentId — check raw first (catalog sources store it there),
  // then fall back to structural fields
  const documentId =
    (raw[documentIdField] as string | undefined) ??
    (searchResult[documentIdField] as string | undefined) ??
    searchResult.uri ??
    `unknown://${Date.now()}`;

  // Determine title
  const title =
    (raw[titleField] as string | undefined) ??
    (searchResult[titleField] as string | undefined) ??
    searchResult.title ??
    'Untitled';

  // Determine clickableUri
  const clickableUri =
    (raw['clickableuri'] as string | undefined) ??
    searchResult.clickUri ??
    documentId;

  // Build the flat document — start with required fields
  const doc: CatalogDocument = {
    documentId,
    title,
    clickableuri: clickableUri,
  };

  // Invert the field mapping for quick lookup: sourceLower -> targetField
  const mappingLookup = new Map<string, string>();
  for (const [source, target] of Object.entries(fieldMapping)) {
    mappingLookup.set(source.toLowerCase(), target);
  }

  // Process raw fields
  for (const [key, value] of Object.entries(raw)) {
    const lowerKey = key.toLowerCase();

    // Skip excluded fields
    if (excludeSet.has(lowerKey)) continue;

    // Skip null/undefined/empty values
    if (value === null || value === undefined || value === '') continue;

    // Skip fields that duplicate structural doc fields we already set
    if (lowerKey === 'documentid' || lowerKey === 'title' || lowerKey === 'clickableuri') continue;

    // Check if this field has a mapping
    const mappedTarget = mappingLookup.get(lowerKey);
    if (mappedTarget) {
      doc[mappedTarget] = value;
    } else if (includeAllFields) {
      // Include unmapped fields as-is
      doc[key] = value;
    }
    // If includeAllFields is false and field is not mapped, skip it
  }

  // Dictionary fields (only present when search.dictionaryFields is on). The Push/Stream
  // API takes a key-value field as an object; the "" key sets the field's default value
  // (a "default" key would be indexed as an ordinary key named "default"). These replace
  // the plain raw value, which holds only the default.
  for (const [key, entry] of Object.entries(searchResult.rawKeyValueEntries ?? {})) {
    const lowerKey = key.toLowerCase();
    if (excludeSet.has(lowerKey)) continue;
    const target = mappingLookup.get(lowerKey) ?? (includeAllFields ? key : undefined);
    if (!target) continue;
    const others = entry.others ?? {};
    const hasDefault = entry.default !== undefined && entry.default !== null;
    // Only a default value: push it plain, as the original feed did. An object here would
    // also turn the metadata into key-value form for every mapping that reads it, and a
    // non-dictionary field mapped from it (e.g. title=%[ec_name]) would come out empty.
    if (Object.keys(others).length === 0) {
      if (hasDefault) doc[target] = entry.default;
      continue;
    }
    const value: Record<string, unknown> = {};
    if (hasDefault) value[''] = entry.default;
    Object.assign(value, others);
    doc[target] = value;
  }

  // Apply static fields (constants defined in config, override any existing)
  for (const [key, value] of Object.entries(staticFields)) {
    doc[key] = value;
  }

  // Add excerpt as searchable body text if available
  if (searchResult.excerpt) {
    doc['data'] = searchResult.excerpt;
  }

  return doc;
}

/**
 * Transform an array of search results into Stream API-compatible catalog documents.
 */
export function transformDocuments(
  searchResults: CoveoSearchResult[],
  transformConfig: TransformConfig,
  options: { quiet?: boolean } = {},
): CatalogDocument[] {
  if (options.quiet) {
    const docs: CatalogDocument[] = [];
    for (const result of searchResults) {
      try {
        docs.push(transformDocument(result, transformConfig));
      } catch (err) {
        console.error(`   ⚠️  Skipped document: ${err instanceof Error ? err.message : String(err)}`);
      }
    }
    return docs;
  }

  console.log(`\n🔄 Transforming ${searchResults.length} documents...`);

  const { fieldMapping = {}, excludeFields = [], includeAllFields, staticFields = {} } =
    transformConfig;
  console.log(`   Field mappings: ${Object.keys(fieldMapping).length}`);
  console.log(`   Static fields:  ${Object.keys(staticFields).length}`);
  console.log(`   Exclude fields: ${excludeFields.length + DEFAULT_EXCLUDE_FIELDS.size}`);
  console.log(`   Include all unmapped fields: ${includeAllFields !== false}`);
  console.log('');

  const transformed: CatalogDocument[] = [];
  let skipped = 0;

  for (const result of searchResults) {
    try {
      const doc = transformDocument(result, transformConfig);
      transformed.push(doc);
    } catch (err) {
      skipped++;
      const message = err instanceof Error ? err.message : String(err);
      console.error(`   ⚠️  Skipped document: ${message}`);
    }
  }

  console.log(`✅ Transformed ${transformed.length} documents (${skipped} skipped)`);

  // Log a sample of fields found
  if (transformed.length > 0) {
    const sampleFields = Object.keys(transformed[0]!);
    console.log(`\n   Sample fields (first doc): ${sampleFields.length} fields`);
    console.log(
      `   ${sampleFields.slice(0, 15).join(', ')}${sampleFields.length > 15 ? '...' : ''}`,
    );
  }

  return transformed;
}
