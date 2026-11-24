/**
 * stream.ts — Push catalog documents to a Coveo Catalog source via the Stream API
 *
 * Streaming uses Coveo's official @coveo/push-api-client (CatalogSource), which retries
 * throttled (429) requests. cleanSource uses direct HTTP calls so it can send an empty
 * payload.
 */
import * as fs from 'node:fs';
import * as path from 'node:path';

import { CatalogSource, Region } from '@coveo/push-api-client';

import type { CatalogDocument, PipelineResult, StreamChunkPayload, StreamConfig } from './types.js';

// ─── Helpers ─────────────────────────────────────────────────────────────────

/**
 * Extract just the hostname from a platform URL.
 * StreamApi expects 'api-au.cloud.coveo.com', not 'https://api-au.cloud.coveo.com'
 */
function extractHostname(platform: string): string {
  return platform.replace(/^https?:\/\//, '').replace(/\/+$/, '');
}

// ─── Official client ─────────────────────────────────────────────────────────

/** Map a platform URL (api-au.cloud.coveo.com) to the client's region. */
function regionFromPlatform(platform: string): Region {
  const host = extractHostname(platform);
  const m = /^(?:api|platform)-([a-z]+)\./.exec(host);
  const code = (m?.[1] ?? 'us').toUpperCase();
  const region = (Region as Record<string, Region>)[code];
  if (!region) throw new Error(`Unknown Coveo region "${code}" in platform ${platform}`);
  return region;
}

// ─── High-level orchestrator ─────────────────────────────────────────────────

/**
 * Stream documents to a Coveo Catalog source with @coveo/push-api-client.
 *
 * `batches` yields documents one export file at a time; each group is written to its own
 * file under `stagingDir`, then the client streams the whole directory:
 * open stream → one chunk per ~5 MB of documents → close stream (full rebuild: documents
 * not in the stream are removed).
 *
 * Client options, chosen on purpose:
 * - createFields: false — do not create fields in the destination org (field limit).
 * - maxConcurrent: 1 — upload chunks one at a time, to stay under the Stream API burst limit.
 * - 429s are retried by the client (retryAfter / maxRetries / timeMultiple from config).
 * - A chunk that still fails throws from onBatchError, which stops the run BEFORE the
 *   stream is closed, so the source keeps its previous content. (The client would
 *   otherwise log the failure and close the stream with a partial catalog.)
 */
export async function streamBatches(
  batches: AsyncIterable<CatalogDocument[]>,
  config: StreamConfig,
  sourceId: string,
  options: { dryRun?: boolean; stagingDir: string },
): Promise<PipelineResult> {
  const { dryRun = false, stagingDir } = options;
  const region = regionFromPlatform(config.platform);

  console.log(`\n📤 Stream API Configuration:`);
  console.log(`   Organization: ${config.org}`);
  console.log(`   Source ID:    ${sourceId}`);
  console.log(`   Region:       ${region}`);
  console.log(`   Retries:      ${config.maxRetries} (first wait ${config.retryAfter} ms, x2 each)`);
  console.log(`   Dry run:      ${dryRun}`);
  console.log('');

  // ── Stage transformed documents as files the client can read ──
  fs.rmSync(stagingDir, { recursive: true, force: true });
  fs.mkdirSync(stagingDir, { recursive: true });
  let total = 0;
  let files = 0;
  let sample: CatalogDocument[] | null = null;
  for await (const group of batches) {
    if (group.length === 0) continue;
    if (!sample) sample = group.slice(0, 3);
    files++;
    fs.writeFileSync(path.join(stagingDir, `docs_${String(files).padStart(5, '0')}.json`), JSON.stringify(group));
    total += group.length;
  }
  console.log(`📝 Staged ${total} documents in ${files} file(s) under ${stagingDir}`);

  if (dryRun) {
    // Validate the first staged file with the client's own parser (no network calls).
    // eslint-disable-next-line @typescript-eslint/no-require-imports
    // The parser is not in the package's public exports, so load it by file path.
    const parserPath = path.join(path.dirname(require.resolve('@coveo/push-api-client')), 'validation', 'parseFile.js');
    const { parseAndGetDocumentBuilderFromJSONDocument } = require(parserPath) as {
      parseAndGetDocumentBuilderFromJSONDocument: (p: string) => Promise<unknown[]>;
    };
    // Parse every staged file, so a document the client rejects fails here, not mid-stream.
    let parsedTotal = 0;
    for (const f of fs.readdirSync(stagingDir).sort()) {
      parsedTotal += (await parseAndGetDocumentBuilderFromJSONDocument(path.join(stagingDir, f))).length;
    }
    console.log(`🏁 DRY RUN — Skipping actual stream. Client parser accepted ${parsedTotal} of ${total} documents.`);

    const samplePayload: StreamChunkPayload = { addOrUpdate: sample ?? [], delete: [] };
    const outputDir = path.resolve(process.cwd(), 'export_output');
    fs.writeFileSync(path.join(outputDir, 'sample_stream_payload.json'), JSON.stringify(samplePayload, null, 2));
    return { searched: 0, transformed: total, streamed: 0, failed: 0, dryRun: true };
  }

  const source = new CatalogSource(config.apiKey, config.org, {
    region,
    retryAfter: config.retryAfter,
    maxRetries: config.maxRetries,
    timeMultiple: 2,
  });

  let streamed = 0;
  let chunk = 0;
  console.log('🔄 Streaming (open → chunks → close)...');
  await source
    .batchStreamDocumentsFromFiles(sourceId, [stagingDir], { createFields: false, maxConcurrent: 1 })
    .onBatchUpload(({ batch, progress }) => {
      chunk++;
      streamed += batch.length;
      const left = progress ? `, ${progress.remainingDocumentCount} left` : '';
      console.log(`   ✓ Chunk ${chunk} uploaded (${batch.length} docs, ${streamed} total${left})`);
    })
    .onBatchError((err, { batch }) => {
      const message = err instanceof Error ? err.message : String(err);
      console.error(`   ✗ Chunk ${chunk + 1} failed after retries (${batch.length} docs): ${message}`);
      console.error('   Stopping WITHOUT closing the stream; the source keeps its previous content.');
      throw err instanceof Error ? err : new Error(message);
    })
    .batch();
  console.log('   ✓ Stream closed — source will update shortly');

  console.log(`\n✅ Stream complete: ${streamed} streamed in ${chunk} chunks, 0 failed`);
  return { searched: 0, transformed: total, streamed, failed: 0, dryRun: false };
}

/**
 * Clean a Coveo Catalog source by opening a stream, pushing an empty AddOrUpdate
 * payload, then closing it. Coveo rebuilds the source with no documents.
 *
 * Uses direct HTTP calls (not coveo-pushapi-cli) so we fully control the payload.
 * Stream API flow:
 *   POST /stream/open          → { streamId, uploadUri }
 *   PUT  {uploadUri} (S3)      → empty batch { AddOrUpdate: [] }
 *   POST /stream/{id}/close    → source emptied
 */
export async function cleanSource(config: StreamConfig, sourceId: string): Promise<void> {
  console.log(`\n🧹 Cleaning source:`);
  console.log(`   Organization: ${config.org}`);
  console.log(`   Source ID:    ${sourceId}`);
  console.log(`   Platform:     ${config.platform}`);
  console.log('');

  const hostname = extractHostname(config.platform);
  const pushBase = `https://${hostname}/push/v1/organizations/${config.org}/sources/${sourceId}`;
  const headers = {
    Authorization: `Bearer ${config.apiKey}`,
    'Content-Type': 'application/json',
  };

  // Step 1: Open stream
  console.log('🔄 Opening stream...');
  const openRes = await fetch(`${pushBase}/stream/open`, { method: 'POST', headers });
  if (!openRes.ok) {
    throw new Error(`Stream open failed (${openRes.status}): ${await openRes.text()}`);
  }
  const { streamId, uploadUri } = (await openRes.json()) as { streamId: string; uploadUri: string };
  console.log(`   ✓ Stream opened (id: ${streamId})`);

  // Step 2: Upload empty JSON file to S3 — signals Coveo to delete all content
  console.log('📦 Uploading empty JSON to S3...');
  const s3Res = await fetch(uploadUri, {
    method: 'PUT',
    headers: {
      'Content-Type': 'application/octet-stream',
      'x-amz-server-side-encryption': 'AES256',
    },
    body: '{}',
  });
  if (!s3Res.ok) {
    throw new Error(`S3 upload failed (${s3Res.status}): ${await s3Res.text()}`);
  }
  console.log('   ✓ Empty JSON uploaded');

  // Step 3: Close stream — Coveo rebuilds source with zero documents
  console.log('🔄 Closing stream...');
  const closeRes = await fetch(`${pushBase}/stream/${streamId}/close`, { method: 'POST', headers });
  if (!closeRes.ok) {
    throw new Error(`Stream close failed (${closeRes.status}): ${await closeRes.text()}`);
  }
  console.log('   ✓ Stream closed — source will be emptied shortly');
}
