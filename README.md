# Catalog Source Copy

Copy documents from a Coveo **catalog source** in one organization to a catalog source in another organization using the **Stream API**.

Supports both **product** and **availability** document types as separate catalog sources (e.g. the Metcash/Campbells pattern).

## Architecture

```
┌──────────────────────┐     ┌──────────────────┐     ┌───────────────────────┐
│  Coveo Search API v2 │────▶│   Transform      │────▶│  Coveo Stream API     │
│  (source org)        │     │  (field mapping)  │     │  (destination org)    │
└──────────────────────┘     └──────────────────┘     └───────────────────────┘
      search.ts                 transform.ts                stream.ts
```

**Flow:**
1. **Search + export** — Query the source org's Search API page by page (`@rowid` cursor) and write each page to `export_output/{products,availability}/export_NNNNN.json` as it arrives
2. **Transform** — Rename/filter/add fields, one export file at a time
3. **Stream** — Open a stream → push document chunks → close the stream (atomic full rebuild)

Memory use stays at one page or one export file, so large catalogs (hundreds of thousands of documents) can be copied.

## Quick Start

1. **Install dependencies**
   ```bash
   cd catalogcopy/catalog_source_copy
   npm install
   ```

2. **Configure credentials**

   Copy the example config and fill in your values:
   ```bash
   cp .config.example.json .config.json
   ```

   Edit `.config.json` — see [Configuration](#configuration) below.

3. **Run**

   ```bash
   # Full pipeline: search → transform → stream (all source types)
   npm start

   # Products only
   npx tsx src/index.ts --source products

   # Availability only
   npx tsx src/index.ts --source availability

   # Search only (export to JSON, no stream)
   npm run search

   # Dry run (search + transform + sample payload, no stream)
   npm run dry-run

   # Stream from previously exported files
   npm run stream

   # Limit documents
   npx tsx src/index.ts --dry-run --limit 50 --source products
   ```

## Commands

| Command | Description |
|---------|-------------|
| `npm start` | Full pipeline: search → transform → stream (all sources) |
| `npm run search` | Search & export only (no stream) |
| `npm run stream` | Stream from `export_output/` files |
| `npm run dry-run` | Search & transform, write sample payload |
| `--source products` | Process only product documents |
| `--source availability` | Process only availability documents |
| `--source all` | Process both (default) |
| `--limit N` | Limit to N documents per source type |
| `--debug` | Verbose HTTP logging |

## Configuration

### `.config.json` structure

```jsonc
{
  "search": {
    // Source organization (where to read documents FROM)
    "org": "source-org-id",
    "apiKey": "search-api-key-with-query-access",
    "platform": "https://platform-au.cloud.coveo.com",
    "numberOfResults": 1000,  // results per page (max 1000)
    "fieldsToInclude": [],    // optional: only fetch these fields (smaller pages)
    "maxPages": 300,          // optional: stop after N pages (default: no limit)
    "dictionaryFields": false, // optional: also export dictionary (key-value) field values
    "sources": {
      "products": {
        "query": "@objecttype==product",    // search query for products
        "pipeline": ""                       // query pipeline (optional)
      },
      "availability": {
        "query": "@objecttype==availability",
        "pipeline": ""
      }
    }
  },
  "stream": {
    // Destination organization (where to WRITE documents TO)
    "platform": "https://api-au.cloud.coveo.com",
    "apiKey": "api-key-with-push-privileges",
    "org": "destination-org-id",
    "batchSize": 500,     // documents per stream chunk
    "maxRetries": 10,     // retries on 429/5xx
    "retryAfter": 5000,   // initial retry delay (ms), doubles on each retry
    "sources": {
      "products": {
        "sourceId": "destination-product-catalog-source-id"
      },
      "availability": {
        "sourceId": "destination-availability-catalog-source-id"
      }
    }
  },
  "transform": {
    // Per-source-type transform configuration
    "products": {
      "fieldMapping": {},           // { "sourceField": "targetField" }
      "excludeFields": [],          // additional fields to drop
      "includeAllFields": true,     // include all non-excluded fields
      "documentIdField": "documentId",
      "titleField": "title",
      "staticFields": {             // constant fields added to every doc
        "objecttype": "product"
      }
    },
    "availability": {
      "fieldMapping": {},
      "excludeFields": [],
      "includeAllFields": true,
      "documentIdField": "documentId",
      "titleField": "title",
      "staticFields": {
        "objecttype": "availability"
      }
    }
  }
}
```

### `search` — Source org query settings

| Key | Description | Default |
|-----|-------------|---------|
| `org` | Source Coveo organization ID | *required* |
| `apiKey` | Search API key with query access | *required* |
| `platform` | Coveo Platform URL (search endpoint) | `https://platform.cloud.coveo.com` |
| `numberOfResults` | Results per page (max 1000) | `1000` |
| `fieldsToInclude` | Only fetch these fields (Search API `fieldsToInclude`); `rowid` is always added for the cursor | all fields |
| `maxPages` | Stop after this many pages | no limit |
| `dictionaryFields` | Also export dictionary (key-value) field values, see [Dictionary fields](#dictionary-fields) | `false` |
| `sources.{type}.query` | Search query for this source type | *required* |
| `sources.{type}.pipeline` | Query pipeline name | `""` |

### `stream` — Destination org stream settings

| Key | Description | Default |
|-----|-------------|---------|
| `platform` | Coveo Push/Stream API URL | *required* |
| `apiKey` | API key with push privileges | *required* |
| `org` | Destination Coveo organization ID | *required* |
| `batchSize` | Documents per stream chunk | `500` |
| `maxRetries` | Max retries on 429/5xx | `10` |
| `retryAfter` | Initial retry delay (ms) | `5000` |
| `sources.{type}.sourceId` | Destination catalog source ID | *required* |

### `transform` — Field transformation (per source type)

| Key | Description | Default |
|-----|-------------|---------|
| `fieldMapping` | `{ sourceField: targetField }` renames | `{}` |
| `excludeFields` | Array of additional field names to drop | `[]` |
| `includeAllFields` | Include all fields not excluded | `true` |
| `documentIdField` | Raw field to use as documentId | `"documentId"` |
| `titleField` | Raw field to use as title | `"title"` |
| `staticFields` | Constants added to every document | `{}` |

## Dictionary fields

A dictionary field holds a default value plus one value per key (for example a price per store). The Search API only returns the default value in a normal query, so by default a copy loses the per-key values.

**To turn it on**, set `search.dictionaryFields` to `true` in `.config.json`:

```json
"search": {
  "dictionaryFields": true
}
```

Then run the pipeline as usual (`npm run search`, `npm start`, or `--dry-run` to check the payload first).

What it changes:
- **Search request:** each query is sent with `debug: true` and `searchHub: "AdminConsole"`, and the URL gets `viewAllContent=1`, the way the Admin Console content browser reads documents. Each result then carries `rawKeyValueEntries`. The log line `Dictionary fields: yes` confirms it is on.
- **Transform:** each dictionary field replaces its plain value. `fieldMapping` and `excludeFields` apply to it like any other field.
  - Default plus keys: pushed as an object, with the default under the `""` key, for example `{ "": 8.76, "store1": 9.10, "store2": 8.50 }`.
  - Default only (no keys): pushed as a plain value. An object would turn the metadata into key-value form, and any non-dictionary field mapped from it (for example `title=%[ec_name]`) would be indexed empty.
- **Page size:** responses are larger. If a page fails with `ResponseExceededMaximumSizeException`, lower `numberOfResults` or set `fieldsToInclude`.
- **Access:** the API key must be allowed to use `viewAllContent` and debug queries.
- **Destination:** the dictionary fields must exist as dictionary fields in the destination org (`createFields` is `false`).

## Files

| File | Description |
|------|-------------|
| `src/index.ts` | Main orchestrator — CLI + pipeline |
| `src/search.ts` | Coveo Search API query + pagination |
| `src/transform.ts` | Field transformation logic |
| `src/stream.ts` | Coveo Stream API client (open/chunk/close) |
| `src/types.ts` | TypeScript interfaces and types |
| `.config.json` | Your credentials (not in git) |
| `.config.example.json` | Example config template |
| `export_output/` | Exported JSON batches from search |

## Stream API Details

This tool uses the **Coveo Stream API** (not Push API) via direct HTTP calls:

1. **Open stream** → `POST /push/v1/organizations/{org}/sources/{sourceId}/stream/open` → returns `{ streamId }`
2. **Push chunks** → `PUT /push/v1/organizations/{org}/sources/{sourceId}/stream/{streamId}/chunk` with `{ addOrUpdate: [...], delete: [] }`
3. **Close stream** → `POST /push/v1/organizations/{org}/sources/{sourceId}/stream/{streamId}/close`

On close, **any documents NOT included in the stream are removed** from the source. This is a full rebuild — the stream replaces the entire source content.

### Document format

Each document is a flat JSON object with `documentId` at the top level:

```json
{
  "documentId": "product://36873",
  "title": "SPC SPAGASAURUS 420GM",
  "clickableuri": "https://example.com/product/36873",
  "objecttype": "product",
  "ec_name": "SPC SPAGASAURUS 420GM",
  "ec_price": 8.76,
  "ec_brand": "SPC",
  "ec_category": "HOT & COLD MEALS"
}
```

### Key differences from Push API

| Aspect | Push API (`pbs_source_indexer`) | Stream API (this tool) |
|--------|-------------------------------|------------------------|
| **Source type** | Push source | Catalog source |
| **Flow** | `REBUILD` → batch upload via file containers → `IDLE` | Open stream → chunks → close |
| **Status management** | Manual (`setSourceStatus`) | Automatic (handled by stream lifecycle) |
| **Document format** | `DocumentBuilder` objects | Flat JSON |
| **Dependencies** | `@coveo/push-api-client` npm package | Zero deps (native `fetch`) |
| **Cleanup** | Manual delete of old docs | Automatic — close removes docs not in stream |

## Search API Pagination

- The Coveo Search API v2 allows max 1000 results per request, and `firstResult` + `numberOfResults` cannot exceed 5000
- The tool sorts by `@rowid` and filters each next page with `@rowid>{last}`, so it never needs `firstResult`
- `rowid` values (~1.8e18) exceed JavaScript's safe integer range; they are parsed from the JSON text and kept as strings
- Duplicate `uniqueId`s are dropped, and the run warns when the written count differs from `totalCount` (documents indexed or removed during the run)
- A response over 20 MB fails (`ResponseExceededMaximumSizeException`). Documents with many fields need a smaller `numberOfResults` or a `fieldsToInclude` list

## Requirements

- **Node.js 18+** (for native `fetch` support)
- **TypeScript** (type-checking via `tsc`, execution via `tsx`)

## Throttling

Streaming uses Coveo's official `@coveo/push-api-client` (`CatalogSource.batchStreamDocumentsFromFiles`):

- Transformed documents are staged under `export_output/stream_<type>/`, then streamed one
  chunk at a time (`maxConcurrent: 1`), with chunks of about 5 MB.
- Throttled requests (429, e.g. `STREAM_API_BURST_LIMIT_REACHED`) are retried by the client:
  `maxRetries` attempts, first wait `retryAfter` ms, doubling each time.
- If a chunk still fails, the run stops **without closing the stream**, so the source keeps
  its previous content (an unclosed stream expires on its own). By default the client would
  log the error and close the stream with a partial catalog.
- `createFields: false`: the client does not create missing fields in the destination org.
- `--dry-run` stages the files and runs the client's own parser over every document, without
  any network calls.

`batchSize` is not used for streaming; the client sizes chunks itself.
