/**
 * stream.ts — Push catalog documents to a Coveo Catalog source via the Stream API
 *
 * Uses direct HTTP calls with retries on 429/5xx (coveo-pushapi-cli swallowed 429s
 * and reported lost chunks as uploaded). Flow:
 *
 *   1. POST  /stream/open         → get streamId + pre-signed S3 uploadUri
 *   2. PUT   {uploadUri} (AWS S3) → upload first chunk payload
 *   3. POST  /stream/{id}/chunk   → get next pre-signed S3 uploadUri
 *   4. PUT   {uploadUri} (AWS S3) → upload next chunk payload
 *      (repeat 3–4 for every subsequent chunk)
 *   5. POST  /stream/{id}/close   → finalize; removes docs not in stream
 *
 * Document payload format: { AddOrUpdate: CatalogDocument[] }
 * Each document must have a `documentId` field (checked case-insensitively by the library).
 */
import * as fs from 'node:fs';
import * as path from 'node:path';

import type { CatalogDocument, PipelineResult, StreamChunkPayload, StreamConfig } from './types.js';

// ─── Helpers ─────────────────────────────────────────────────────────────────

/**
 * Extract just the hostname from a platform URL.
 * StreamApi expects 'api-au.cloud.coveo.com', not 'https://api-au.cloud.coveo.com'
 */
function extractHostname(platform: string): string {
  return platform.replace(/^https?:\/\//, '').replace(/\/+$/, '');
}

// ─── HTTP with throttling retries ────────────────────────────────────────────

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

/** Seconds to wait from a 429: Retry-After header, or "Try again after N seconds" in the body. */
function retryAfterMs(res: Response, body: string, fallbackMs: number): number {
  const header = Number(res.headers.get('retry-after'));
  if (Number.isFinite(header) && header > 0) return header * 1000;
  const m = /after (\d+) seconds/i.exec(body);
  return m ? Number(m[1]) * 1000 : fallbackMs;
}

/**
 * fetch with retries on 429 and 5xx. Waits as long as the API asks (plus 5 s), or
 * retryAfter doubling per attempt. Throws after maxRetries so a failed chunk is never
 * silently skipped.
 */
async function fetchWithRetry(
  url: string,
  init: RequestInit,
  label: string,
  config: StreamConfig,
): Promise<Response> {
  const maxRetries = config.maxRetries ?? 10;
  let backoff = config.retryAfter ?? 5000;
  for (let attempt = 0; ; attempt++) {
    const res = await fetch(url, init);
    if (res.ok) return res;
    const body = await res.text();
    const retryable = res.status === 429 || res.status >= 500;
    if (!retryable || attempt >= maxRetries) {
      throw new Error(`${label} failed (${res.status}) after ${attempt + 1} attempt(s): ${body.slice(0, 500)}`);
    }
    const wait = res.status === 429 ? retryAfterMs(res, body, backoff) + 5000 : backoff;
    console.warn(`   ⏳ ${label}: ${res.status}, retry ${attempt + 1}/${maxRetries} in ${Math.round(wait / 1000)} s`);
    await sleep(wait);
    backoff *= 2;
  }
}

// ─── High-level orchestrator ─────────────────────────────────────────────────

/**
 * Stream documents to a Coveo Catalog source.
 *
 * `batches` yields documents in groups (one export file at a time), so memory use stays
 * at one group. Each group is pushed in chunks of `config.batchSize`. On close, any
 * documents NOT in the stream are removed from the source (full rebuild).
 */
export async function streamBatches(
  batches: AsyncIterable<CatalogDocument[]>,
  config: StreamConfig,
  sourceId: string,
  options: { dryRun?: boolean } = {},
): Promise<PipelineResult> {
  const { batchSize = 500 } = config;
  const { dryRun = false } = options;

  console.log(`\n📤 Stream API Configuration:`);
  console.log(`   Organization: ${config.org}`);
  console.log(`   Source ID:    ${sourceId}`);
  console.log(`   Platform:     ${config.platform}`);
  console.log(`   Batch size:   ${batchSize}`);
  console.log(`   Dry run:      ${dryRun}`);
  console.log('');

  // ── Dry run: count documents and chunks, write a sample payload ──
  if (dryRun) {
    let total = 0;
    let chunks = 0;
    let sample: CatalogDocument[] | null = null;
    for await (const group of batches) {
      if (!sample) sample = group.slice(0, 3);
      total += group.length;
      chunks += Math.ceil(group.length / batchSize);
    }
    console.log('🏁 DRY RUN — Skipping actual stream.');
    console.log(`   Total: ${total} documents`);
    console.log(`   Chunks: ${chunks}`);

    const samplePayload: StreamChunkPayload = { addOrUpdate: sample ?? [], delete: [] };
    const outputDir = path.resolve(process.cwd(), 'export_output');
    fs.mkdirSync(outputDir, { recursive: true });
    const samplePath = path.join(outputDir, 'sample_stream_payload.json');
    fs.writeFileSync(samplePath, JSON.stringify(samplePayload, null, 2));
    console.log(`   Sample payload written to: ${samplePath}`);

    return { searched: 0, transformed: total, streamed: 0, failed: 0, dryRun: true };
  }

  // ── Real stream ──
  const hostname = extractHostname(config.platform);
  const pushBase = `https://${hostname}/push/v1/organizations/${config.org}/sources/${sourceId}`;
  const headers = { Authorization: `Bearer ${config.apiKey}`, 'Content-Type': 'application/json' };
  const chunkDelayMs = config.chunkDelayMs ?? 1000;
  let streamed = 0;
  let chunk = 0;

  console.log('🔄 Opening stream...');
  const openRes = await fetchWithRetry(`${pushBase}/stream/open`, { method: 'POST', headers }, 'Stream open', config);
  const { streamId, uploadUri: firstUri } = (await openRes.json()) as { streamId: string; uploadUri: string };
  console.log(`   ✓ Stream opened (id: ${streamId})`);
  let nextUri: string | null = firstUri;

  // Any error below propagates WITHOUT closing the stream: closing would replace the
  // source with only the documents sent so far. An unclosed stream expires on its own.
  for await (const group of batches) {
    for (let start = 0; start < group.length; start += batchSize) {
      const batch = group.slice(start, start + batchSize);
      chunk++;
      let uri = nextUri;
      if (!uri) {
        const res = await fetchWithRetry(`${pushBase}/stream/${streamId}/chunk`, { method: 'POST', headers }, `Chunk ${chunk} request`, config);
        uri = ((await res.json()) as { uploadUri: string }).uploadUri;
      }
      await fetchWithRetry(
        uri,
        {
          method: 'PUT',
          headers: { 'Content-Type': 'application/octet-stream', 'x-amz-server-side-encryption': 'AES256' },
          body: JSON.stringify({ AddOrUpdate: batch }),
        },
        `Chunk ${chunk} upload`,
        config,
      );
      nextUri = null;
      streamed += batch.length;
      console.log(`   ✓ Chunk ${chunk} uploaded (${batch.length} docs, ${streamed} total)`);
      if (chunkDelayMs > 0) await sleep(chunkDelayMs);
    }
  }

  console.log('\n🔄 Closing stream...');
  await fetchWithRetry(`${pushBase}/stream/${streamId}/close`, { method: 'POST', headers }, 'Stream close', config);
  console.log('   ✓ Stream closed — source will update shortly');

  console.log(`\n✅ Stream complete: ${streamed} streamed in ${chunk} chunks, 0 failed`);
  return { searched: 0, transformed: streamed, streamed, failed: 0, dryRun: false };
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
