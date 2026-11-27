/**
 * search.ts — Query the Coveo Search API and export every matching document to disk
 *
 * Paginates with an @rowid cursor: sort by @rowid ascending and use each page's last
 * rowid as a "greater than" filter for the next page. Each page is written to its own
 * export file as soon as it arrives, so memory use stays at one page regardless of how
 * many documents match.
 */
import * as fs from 'node:fs';
import * as path from 'node:path';

import type { Config, CoveoSearchResponse, SourceQuery } from './types.js';

const DEBUG = process.env['DEBUG'] === '1' || process.argv.includes('--debug');

export const EXPORT_FILE_PREFIX = 'export_';

export interface ExportResult {
  written: number;
  totalCount: number | null;
  files: number;
  duplicates: number;
}

/** List export files in a directory, in page order. */
export function listExportFiles(exportDir: string): string[] {
  if (!fs.existsSync(exportDir)) return [];
  return fs
    .readdirSync(exportDir)
    .filter((f) => f.startsWith(EXPORT_FILE_PREFIX) && f.endsWith('.json'))
    .sort()
    .map((f) => path.join(exportDir, f));
}

/**
 * Query all documents matching the configured query and write one export file per page.
 * Old export files in `outputDir` are removed first.
 */
export async function exportAllDocuments(
  config: Config,
  sourceQuery: SourceQuery,
  outputDir: string,
  options: { limit?: number | null } = {},
): Promise<ExportResult> {
  const pageSize = config.search.numberOfResults || 1000;
  const { org, apiKey, platform } = config.search;
  // The cursor needs rowid on every result, so always request it.
  const fieldsToInclude = config.search.fieldsToInclude?.length
    ? Array.from(new Set([...config.search.fieldsToInclude, 'rowid']))
    : undefined;
  const maxPages = config.search.maxPages ?? Infinity;
  const limit = options.limit ?? null;
  const dictionaryFields = config.search.dictionaryFields === true;
  // viewAllContent needs a token with the "View all content" privilege (an admin/CLI token).
  const searchUrl = `${platform}/rest/search/v2?organizationId=${org}${dictionaryFields ? '&viewAllContent=1' : ''}`;

  console.log(`\n🔍 Querying Coveo Search API...`);
  console.log(`   Organization: ${org}`);
  console.log(`   Query: ${sourceQuery.query}`);
  console.log(`   Pipeline: ${sourceQuery.pipeline || '(default)'}`);
  console.log(`   Platform: ${platform}`);
  console.log(`   Page size: ${pageSize}`);
  console.log(`   Fields: ${fieldsToInclude?.length ? `${fieldsToInclude.length} (fieldsToInclude)` : 'all'}`);
  console.log(`   Max pages: ${maxPages === Infinity ? 'no limit' : maxPages}`);
  console.log(`   Dictionary fields: ${dictionaryFields ? 'yes (debug, AdminConsole, viewAllContent)' : 'no'}`);
  if (limit) console.log(`   Limit: ${limit} documents`);
  console.log('');

  fs.mkdirSync(outputDir, { recursive: true });
  for (const old of listExportFiles(outputDir)) fs.unlinkSync(old);

  // rowid values (~1.8e18) exceed Number.MAX_SAFE_INTEGER, so keep them as exact strings.
  let lastRowId: string | null = null;
  const seen = new Set<string>();
  let duplicates = 0;
  let totalCount: number | null = null;
  let written = 0;
  let page = 0;

  while (page < maxPages) {
    const cursorFilter = lastRowId !== null ? `@rowid>${lastRowId}` : '';
    const aq = cursorFilter ? `${sourceQuery.query} ${cursorFilter}` : sourceQuery.query;

    const body: Record<string, unknown> = {
      q: '',
      aq,
      numberOfResults: pageSize,
      firstResult: 0,
      sortCriteria: 'fieldascending',
      sortField: '@rowid',
      pipeline: sourceQuery.pipeline || '',
    };
    if (fieldsToInclude?.length) body['fieldsToInclude'] = fieldsToInclude;
    if (dictionaryFields) {
      // A debug query returns rawKeyValueEntries; AdminConsole is the Admin Console's hub.
      body['debug'] = true;
      body['searchHub'] = 'AdminConsole';
    }

    if (DEBUG) {
      console.log(`\n── DEBUG: Request (page ${page + 1}) ──`);
      console.log(`   cursor (lastRowId): ${lastRowId}`);
      console.log(`   aq: ${aq}`);
    }

    const response = await fetch(searchUrl, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        Authorization: `Bearer ${apiKey}`,
        Accept: 'application/json',
      },
      body: JSON.stringify(body),
    });

    if (!response.ok) {
      const errorText = await response.text();
      throw new Error(`Search API error (${response.status}): ${errorText.slice(0, 2000)}`);
    }

    // Parse with the source-text reviver so 64-bit integer fields keep their exact digits.
    const text = await response.text();
    const data = JSON.parse(text, (key, value, context?: { source?: string }) =>
      (key === 'rowid' || key === 'sysrowid') && typeof value === 'number' && context?.source
        ? context.source
        : value,
    ) as CoveoSearchResponse;

    if (totalCount === null) {
      totalCount = data.totalCount;
      console.log(`   Total documents found: ${totalCount}`);
      console.log('');
    }

    const results = data.results || [];
    if (results.length === 0) break;

    const fresh = results.filter((r) => {
      if (seen.has(r.uniqueId)) {
        duplicates++;
        return false;
      }
      seen.add(r.uniqueId);
      return true;
    });
    const toWrite = limit ? fresh.slice(0, Math.max(0, limit - written)) : fresh;

    if (toWrite.length > 0) {
      const file = path.join(outputDir, `${EXPORT_FILE_PREFIX}${String(page + 1).padStart(5, '0')}.json`);
      fs.writeFileSync(file, JSON.stringify(toWrite));
      written += toWrite.length;
    }
    console.log(`   Page ${page + 1}: ${results.length} fetched, ${written} / ${limit ?? totalCount} written`);

    if (limit && written >= limit) break;

    // Advance cursor
    const lastResult = results[results.length - 1]!;
    const raw = lastResult.raw?.['rowid'] ?? lastResult.raw?.['sysrowid'];
    if (typeof raw === 'string' && /^\d+$/.test(raw)) lastRowId = raw;
    else throw new Error(`Could not read an exact rowid from the last result (got ${JSON.stringify(raw)})`);

    if (results.length < pageSize) break;

    page++;
  }

  const files = listExportFiles(outputDir).length;
  console.log(`\n✅ Search complete: ${written} documents written to ${files} file(s) in ${outputDir}`);
  if (duplicates > 0) console.warn(`   ⚠️  Dropped ${duplicates} duplicate results (same uniqueId)`);
  if (!limit && totalCount !== null && written !== totalCount) {
    console.warn(`   ⚠️  Wrote ${written} but totalCount was ${totalCount} (documents changed during the run?)`);
  }
  if (page >= maxPages) console.warn(`   ⚠️  Stopped at maxPages (${maxPages})`);
  return { written, totalCount, files, duplicates };
}
