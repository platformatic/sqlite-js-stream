import { test } from 'node:test';
import assert from 'node:assert/strict';
import { existsSync, mkdtempSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import { setTimeout as sleep } from 'node:timers/promises';
import { GetObjectCommand, HeadObjectCommand, ListObjectsV2Command, PutObjectCommand, S3Client } from '@aws-sdk/client-s3';

import {
  ErrGenerationSuperseded,
  Replica,
  SnapshotLevel,
  calcRestorePlan,
  formatFilename,
  marshalHeader,
  type FileInfo,
  type Header,
} from '@platformatic/sqlite-js-stream';

import { GenerationObjectName, S3ReplicaClient, isFenced, type GenerationFence, type S3ClientLike } from '../src/index.ts';
import { MemoryS3 } from './helpers/memory-s3.ts';
import { createWALDB } from './helpers/db.ts';

const levels: number[] = [];
for (let level = 0; level <= SnapshotLevel; level++) levels.push(level);

function makeBody(minTXID: bigint, maxTXID: bigint = minTXID): Uint8Array {
  const hdr: Header = {
    version: 3,
    flags: 0,
    pageSize: 4096,
    commit: 1,
    minTXID,
    maxTXID,
    timestamp: 1700000000000n,
    preApplyChecksum: 0n,
    walOffset: 0n,
    walSize: 0n,
    walSalt1: 0,
    walSalt2: 0,
    nodeID: 0n,
  };
  const header = marshalHeader(hdr);
  const body = new Uint8Array(header.length + 3);
  body.set(header, 0);
  return body;
}

async function* iter(body: Uint8Array): AsyncIterable<Uint8Array> {
  yield body;
}

async function write(client: S3ReplicaClient, level: number, txID: bigint): Promise<void> {
  await client.writeLtxFile({ level, minTXID: txID, maxTXID: txID }, iter(makeBody(txID)));
}

function keyOf(level: number, minTXID: bigint, maxTXID: bigint): string {
  return `b/db/ltx/${level}/${formatFilename(minTXID, maxTXID)}`;
}

/** Stores a file as a writer of `generation` would have, with no request (null: an unfenced writer). */
function put(s3: MemoryS3, level: number, minTXID: bigint, maxTXID: bigint, generation: bigint | null): void {
  const metadata: Record<string, string> = {};
  if (generation !== null) metadata['ltx-generation'] = generation.toString();
  s3.objects.set(keyOf(level, minTXID, maxTXID), { body: Buffer.from(makeBody(minTXID, maxTXID)), metadata, lastModified: new Date() });
}

function putGenerationObject(s3: MemoryS3, generation: bigint, fences: readonly GenerationFence[]): void {
  const encoded: Array<{ generation: string; txid: string }> = [];
  for (const f of fences) encoded.push({ generation: f.generation.toString(), txid: f.txid.toString() });
  s3.objects.set(`b/db/${GenerationObjectName}`, {
    body: Buffer.from(JSON.stringify({ generation: generation.toString(), fences: encoded })),
    metadata: {},
    lastModified: new Date(),
  });
}

// These tests count the requests of files under their plain names, whose generation is asked to the store
function newClient(s3: MemoryS3, generation: bigint | null = null): S3ReplicaClient {
  return new S3ReplicaClient({ bucket: 'b', prefix: 'db', client: s3, generation, generationInKey: false, smallUploads: false });
}

function name(info: FileInfo): string {
  return `${info.level}/${info.minTXID}-${info.maxTXID}`;
}

/** The files of every level, each level listed on its own: the reference. */
async function perLevel(client: S3ReplicaClient): Promise<FileInfo[]> {
  const out: FileInfo[] = [];
  for (const level of levels) {
    for await (const info of client.ltxFiles({ level, seek: 0n, useMetadata: false })) out.push(info);
  }
  return out;
}

function names(infos: readonly FileInfo[]): string[] {
  const out: string[] = [];
  for (const info of infos) out.push(name(info));
  return out.sort();
}

interface Counts {
  /** Reads of the generation object. */
  fences: number;
  lists: number;
  /** HeadObject requests: the generation of a file. */
  heads: number;
}

function count(s3: MemoryS3): Counts {
  const counts = { fences: 0, lists: 0, heads: 0 };
  s3.onSend = (command) => {
    if (command instanceof GetObjectCommand && command.input.Key === `db/${GenerationObjectName}`) counts.fences++;
    if (command instanceof ListObjectsV2Command) counts.lists++;
    if (command instanceof HeadObjectCommand) counts.heads++;
  };
  return counts;
}

/**
 * A replica which two owners wrote: generation 1 (fence at TXID 0) wrote the
 * TXIDs 1 to `first` at level 0, generation 2 registered and wrote the
 * following ones up to `last`, with a snapshot of everything.
 */
async function twoOwners(s3: MemoryS3, first: bigint, last: bigint): Promise<S3ReplicaClient> {
  const old = newClient(s3, 1n);
  await old.registerGeneration(1n);
  for (let txID = 1n; txID <= first; txID++) await write(old, 0, txID);
  const owner = newClient(s3, 2n);
  await owner.registerGeneration(2n);
  for (let txID = first + 1n; txID <= last; txID++) await write(owner, 0, txID);
  put(s3, SnapshotLevel, 1n, last, 2n);
  return owner;
}

// A: the generation of a file is asked for only when it can matter

test('the position costs one HeadObject, not one for each file', async () => {
  const s3 = new MemoryS3();
  await twoOwners(s3, 20n, 40n);

  // Level by level, as before: every file ends above the lowest fence (TXID 0)
  const reference = newClient(s3);
  let counts = count(s3);
  assert.equal((await perLevel(reference)).length, 41);
  assert.deepEqual(counts, { fences: levels.length, lists: levels.length, heads: 41 });

  const reader = newClient(s3);
  counts = count(s3);
  assert.equal(await reader.maxTXID(), 40n);
  assert.deepEqual(counts, { fences: 2, lists: 1, heads: 1 });

  // The next owner: its registration scans the levels the same way
  const next = newClient(s3, 3n);
  counts = count(s3);
  assert.equal(await next.registerGeneration(3n), 40n);
  assert.deepEqual(counts, { fences: 3, lists: 1, heads: 1 });
  assert.deepEqual((await next.getGenerationState())?.fences.at(-1), { generation: 3n, txid: 40n });
});

test('the position looks below the files of a superseded writer, a page at a time', async () => {
  const s3 = new MemoryS3();
  s3.maxKeys = 7;
  await twoOwners(s3, 10n, 20n);
  // Uploads of the first owner which landed after the fence of the second one (TXID 10)
  for (let txID = 21n; txID <= 45n; txID++) put(s3, 0, txID, txID, 1n);
  put(s3, 3, 1n, 60n, 1n);
  put(s3, SnapshotLevel, 1n, 50n, 1n);

  const reader = newClient(s3);
  const counts = count(s3);
  assert.equal(await reader.maxTXID(), 20n);
  // 48 objects in pages of 7
  assert.equal(counts.lists, 7);
  // The hidden files had to be asked for, the 20 files below the position did not all
  assert.ok(counts.heads >= 27 && counts.heads < 48, `${counts.heads} HeadObject requests`);

  let max = 0n;
  for (const info of await perLevel(newClient(s3))) {
    if (info.maxTXID > max) max = info.maxTXID;
  }
  assert.equal(max, 20n);

  const next = newClient(s3, 3n);
  assert.equal(await next.registerGeneration(3n), 20n);
  assert.deepEqual((await next.getGenerationState())?.fences.at(-1), { generation: 3n, txid: 20n });
});

test('files of a superseded generation above a fence stay hidden: cold cache, warm cache, two clients', async () => {
  const s3 = new MemoryS3();
  const owner = await twoOwners(s3, 3n, 6n);
  // The first owner, superseded at TXID 3: late uploads above the fence, and one below it
  put(s3, 0, 7n, 7n, 1n);
  put(s3, 1, 4n, 9n, 1n);
  put(s3, SnapshotLevel, 1n, 8n, 1n);
  put(s3, 1, 1n, 3n, 1n);
  const expected = ['0/1-1', '0/2-2', '0/3-3', '0/4-4', '0/5-5', '0/6-6', '1/1-3', '9/1-6'];

  const check = async (client: S3ReplicaClient): Promise<void> => {
    assert.equal(await client.maxTXID(), 6n);
    assert.deepEqual(names(await client.ltxFilesAbove({ after: 0n, useMetadata: false })), expected);
    assert.deepEqual(names(await client.ltxFilesAbove({ after: 5n, useMetadata: false })), ['0/6-6', '9/1-6']);
    assert.deepEqual(names(await perLevel(client)), expected);
  };

  // Cold: a client which never listed. Warm: the same one again.
  const cold = newClient(s3);
  await check(cold);
  const counts = count(s3);
  await check(cold);
  // Warm, a listing asks again for the 3 files its cache hides, and for no visible one
  counts.heads = 0;
  assert.deepEqual(names(await perLevel(cold)), expected);
  assert.equal(counts.heads, 3);
  counts.heads = 0;
  assert.deepEqual(names(await cold.ltxFilesAbove({ after: 0n, useMetadata: false })), expected);
  assert.equal(counts.heads, 3);
  // The position never uses the cache: the 3 hidden files above it, then the highest visible ones
  counts.heads = 0;
  assert.equal(await cold.maxTXID(), 6n);
  assert.equal(counts.heads, 7);

  // Another client of the same process asks again: the generations are not shared between clients
  const other = newClient(s3);
  await check(other);
  assert.ok(counts.heads > 0);

  // The position first, then the files: the scan of the position warmed the cache for one file only
  const scanned = newClient(s3);
  assert.equal(await scanned.maxTXID(), 6n);
  assert.deepEqual(names(await perLevel(scanned)), expected);

  // The owner, which knows its own files
  await check(owner);

  // A new owner: the fence it records is the position, and the hidden files stay hidden
  const next = newClient(s3, 3n);
  assert.equal(await next.registerGeneration(3n), 6n);
  await check(next);
  await check(newClient(s3));
});

test('the position and the listings agree with a listing of each level, whatever the fences', async () => {
  let seed = 12345;
  const random = (n: number): number => {
    seed = (seed * 1103515245 + 12345) & 0x7fffffff;
    return seed % n;
  };

  for (let round = 0; round < 60; round++) {
    const s3 = new MemoryS3();
    s3.maxKeys = 1 + random(9);
    const fences: GenerationFence[] = [];
    const generations = random(5);
    for (let g = 1; g <= generations; g++) {
      if (random(4) !== 0) fences.push({ generation: BigInt(g), txid: BigInt(random(30)) });
    }
    if (generations > 0) putGenerationObject(s3, BigInt(generations), fences);

    const truth: Array<{ info: string; maxTXID: bigint }> = [];
    const files = random(40);
    for (let i = 0; i < files; i++) {
      const level = random(levels.length);
      const minTXID = BigInt(1 + random(30));
      const maxTXID = minTXID + BigInt(random(4));
      const generation = random(6) === 0 ? null : BigInt(random(generations + 2));
      if (s3.objects.has(keyOf(level, minTXID, maxTXID))) continue;
      put(s3, level, minTXID, maxTXID, generation);
      if (isFenced(fences, generation ?? 0n, maxTXID)) truth.push({ info: `${level}/${minTXID}-${maxTXID}`, maxTXID });
    }
    // Keys which are not files of a level
    s3.objects.set('b/db/ltx/0/notes.txt', { body: Buffer.from('x'), metadata: {}, lastModified: new Date() });
    s3.objects.set('b/db/ltx/10/0000000000000063-0000000000000063.ltx', { body: Buffer.from('x'), metadata: {}, lastModified: new Date() });
    s3.objects.set('b/db/ltx/01/0000000000000063-0000000000000063.ltx', { body: Buffer.from('x'), metadata: {}, lastModified: new Date() });
    s3.objects.set('b/db/ltx/0000000000000063-0000000000000063.ltx', { body: Buffer.from('x'), metadata: {}, lastModified: new Date() });

    let max = 0n;
    const all: string[] = [];
    for (const f of truth) {
      all.push(f.info);
      if (f.maxTXID > max) max = f.maxTXID;
    }
    all.sort();
    assert.deepEqual(names(await perLevel(newClient(s3))), all, `round ${round}: each level`);
    assert.equal(await newClient(s3).maxTXID(), max, `round ${round}: position`);

    const after = BigInt(random(34));
    const above: string[] = [];
    for (const f of truth) {
      if (f.maxTXID > after) above.push(f.info);
    }
    above.sort();
    const client = newClient(s3);
    assert.deepEqual(names(await client.ltxFilesAbove({ after, useMetadata: false })), above, `round ${round}: above ${after}`);
    assert.deepEqual(names(await client.ltxFilesAbove({ after: 0n, useMetadata: false })), all, `round ${round}: all`);

    const minLevel = random(levels.length);
    const maxLevel = minLevel + random(levels.length - minLevel);
    const expected: string[] = [];
    for (const f of all) {
      const level = Number(f.slice(0, f.indexOf('/')));
      if (level >= minLevel && level <= maxLevel) expected.push(f);
    }
    assert.deepEqual(names(await newClient(s3).ltxFilesAbove({ after: 0n, minLevel, maxLevel, useMetadata: false })), expected, `round ${round}: levels`);

    // A registration records the position it returns
    const next = newClient(s3, BigInt(generations + 1));
    assert.equal(await next.registerGeneration(BigInt(generations + 1)), max, `round ${round}: registration`);
    assert.deepEqual((await next.getGenerationState())?.fences.at(-1), { generation: BigInt(generations + 1), txid: max });
  }
});

test('a file replaced with the same bytes keeps its ETag: a client which cached its generation does not hide it', async () => {
  const s3 = new MemoryS3();
  const old = newClient(s3, 1n);
  await old.registerGeneration(1n);
  await write(old, 0, 1n);
  const owner = newClient(s3, 2n);
  await owner.registerGeneration(2n); // fence at TXID 1
  // A late upload of the superseded writer, above the fence
  put(s3, 0, 2n, 2n, 1n);

  // Three clients remember the generation of the hidden file, under its key and ETag
  const stale = newClient(s3);
  const lister = newClient(s3);
  const registrant = newClient(s3);
  for (const client of [stale, lister, registrant]) {
    assert.deepEqual(names(await perLevel(client)), ['0/1-1']);
    assert.equal(await client.maxTXID(), 1n);
  }

  // The owner writes the same transaction, with the same bytes: it replaces the file, whose ETag does not change
  const before = s3.objects.get(keyOf(0, 2n, 2n))!;
  await write(owner, 0, 2n);
  const replaced = s3.objects.get(keyOf(0, 2n, 2n))!;
  assert.equal(replaced.metadata['ltx-generation'], '2');
  assert.deepEqual(replaced.body, before.body);
  assert.deepEqual(names(await perLevel(owner)), ['0/1-1', '0/2-2']);

  // The file is acknowledged: every client sees it, whatever its cache holds, in the position and in the listings
  assert.equal(await stale.maxTXID(), 2n);
  assert.deepEqual(names(await lister.ltxFilesAbove({ after: 0n, useMetadata: false })), ['0/1-1', '0/2-2']);
  assert.deepEqual(names(await perLevel(lister)), ['0/1-1', '0/2-2']);

  // The next owner registers with a client which holds the old generation: its fence is not below the file
  assert.equal(await registrant.registerGeneration(3n), 2n);
  assert.deepEqual((await registrant.getGenerationState())?.fences.at(-1), { generation: 3n, txid: 2n });
  const reader = newClient(s3);
  assert.equal(await reader.maxTXID(), 2n);
  assert.deepEqual(names(await perLevel(reader)), ['0/1-1', '0/2-2']);
  assert.deepEqual(names(await reader.ltxFilesAbove({ after: 0n, useMetadata: false })), ['0/1-1', '0/2-2']);
});

test('a file deleted then written again with the same bytes by a superseded writer does not raise the position', async () => {
  const s3 = new MemoryS3();
  const old = newClient(s3, 1n);
  await old.registerGeneration(1n);
  await write(old, 0, 1n);
  const owner = newClient(s3, 2n);
  await owner.registerGeneration(2n); // fence at TXID 1
  await write(owner, 0, 2n);

  const client = newClient(s3);
  assert.equal(await client.maxTXID(), 2n);
  assert.deepEqual(names(await perLevel(client)), ['0/1-1', '0/2-2']);

  // The owner deletes its file, and a delayed upload of the first writer lands under the same key, same bytes
  await owner.deleteLtxFiles([{ level: 0, minTXID: 2n, maxTXID: 2n, size: 0, createdAt: 0 }]);
  put(s3, 0, 2n, 2n, 1n);
  assert.equal(await newClient(s3).maxTXID(), 1n);

  // The client remembers generation 2 for that key and ETag. Its position, and the fence of a registration, do
  // not use the cache.
  assert.equal(await client.maxTXID(), 1n);
  assert.equal(await client.registerGeneration(3n), 1n);
  assert.deepEqual((await client.getGenerationState())?.fences.at(-1), { generation: 3n, txid: 1n });
});

// B: one listing for all the levels

test('the levels are listed with one request for each page of the replica', async () => {
  const s3 = new MemoryS3();
  const client = newClient(s3);
  for (const level of levels) {
    for (let txID = 1n; txID <= 3n; txID++) await write(client, level, txID + BigInt(level));
  }

  let counts = count(s3);
  assert.equal(await client.maxTXID(), 12n);
  assert.deepEqual(counts, { fences: 2, lists: 1, heads: 0 });
  counts = count(s3);
  assert.equal((await client.ltxFilesAbove({ after: 0n, useMetadata: false })).length, 30);
  assert.deepEqual(counts, { fences: 2, lists: 1, heads: 0 });

  // 30 objects in pages of 4
  s3.maxKeys = 4;
  counts = count(s3);
  assert.equal(await client.maxTXID(), 12n);
  assert.deepEqual(counts, { fences: 2, lists: 8, heads: 0 });
  counts = count(s3);
  const files = await client.ltxFilesAbove({ after: 0n, useMetadata: false });
  assert.deepEqual(counts, { fences: 2, lists: 8, heads: 0 });
  // In the order of the levels, as a listing of each level
  assert.deepEqual(files, await perLevel(client));
});

// C: the registration returns the position

test('registerGeneration returns the position of a first registration and of a later one', async () => {
  const s3 = new MemoryS3();
  const first = newClient(s3, 1n);
  assert.equal(await first.registerGeneration(1n), 0n);
  await write(first, 0, 1n);
  await write(first, 0, 2n);

  // The same generation again: no fence to record, the position is the one of the scan
  const again = newClient(s3, 1n);
  let counts = count(s3);
  assert.equal(await again.registerGeneration(1n), 2n);
  assert.deepEqual(counts, { fences: 3, lists: 1, heads: 1 });
  assert.deepEqual((await again.getGenerationState())?.fences, [{ generation: 1n, txid: 0n }]);

  const next = newClient(s3, 2n);
  counts = count(s3);
  const position = await next.registerGeneration(2n);
  assert.deepEqual(counts, { fences: 3, lists: 1, heads: 1 });
  assert.equal(position, 2n);
  // What a scan right after would find, at the cost of two reads of the fences and one listing more
  counts = count(s3);
  assert.equal(await next.maxTXID(), position);
  assert.deepEqual(counts, { fences: 2, lists: 1, heads: 1 });
});

test('registerGeneration returns no position when the same generation records its fence during the scan', async () => {
  const s3 = new MemoryS3();
  const first = newClient(s3, 1n);
  await first.registerGeneration(1n);
  await write(first, 0, 1n);

  const client = newClient(s3, 2n);
  let done = false;
  s3.onSend = async (command) => {
    if (done || !(command instanceof ListObjectsV2Command)) return;
    done = true;
    // Another registration of generation 2 completes, and a file is written under it
    const twin = newClient(s3, 2n);
    assert.equal(await twin.registerGeneration(2n), 1n);
    await write(twin, 0, 2n);
  };
  // The scan listed after the twin wrote, but the fences it used were read before: nothing proves its TXID
  assert.equal(await client.registerGeneration(2n), undefined);
  s3.onSend = null;
  assert.deepEqual((await client.getGenerationState())?.fences.at(-1), { generation: 2n, txid: 1n });
  assert.equal(await client.maxTXID(), 2n);
});

test('registerGeneration fails when a higher generation registers during the scan', async () => {
  const s3 = new MemoryS3();
  const first = newClient(s3, 1n);
  await first.registerGeneration(1n);
  await write(first, 0, 1n);

  const client = newClient(s3, 2n);
  let done = false;
  s3.onSend = async (command) => {
    if (done || !(command instanceof ListObjectsV2Command)) return;
    done = true;
    await newClient(s3, 3n).registerGeneration(3n);
  };
  await assert.rejects(client.registerGeneration(2n), ErrGenerationSuperseded);
  s3.onSend = null;
  // The compare-and-swap of the fence did not happen
  assert.deepEqual((await client.getGenerationState())?.fences, [
    { generation: 1n, txid: 0n },
    { generation: 3n, txid: 1n },
  ]);
});

test('the position of a registration leaves out an upload of the former owner which lands during the scan', async () => {
  const s3 = new MemoryS3();
  const first = newClient(s3, 1n);
  await first.registerGeneration(1n);
  await write(first, 0, 1n);

  const client = newClient(s3, 2n);
  // Lands once the levels are listed, while the generation of the latest file is asked for
  s3.onSend = (command) => {
    if (command instanceof HeadObjectCommand) put(s3, 0, 2n, 2n, 1n);
  };
  assert.equal(await client.registerGeneration(2n), 1n);
  s3.onSend = null;
  assert.ok(s3.objects.has(keyOf(0, 2n, 2n)));
  assert.equal(await client.maxTXID(), 1n);
  assert.equal(await newClient(s3).maxTXID(), 1n);
  assert.deepEqual(names(await perLevel(newClient(s3))), ['0/1-1']);
});

// D: the scans of all the levels of a Replica

/**
 * When the listing of the levels is first sent, a new owner registers
 * generation 2 (fence at TXID 1), and a delayed upload of the old owner then
 * lands, above the fence.
 */
function supersedeDuringListing(s3: MemoryS3, level: number, minTXID: bigint, maxTXID: bigint): void {
  let done = false;
  s3.onSend = async (command) => {
    if (done || !(command instanceof ListObjectsV2Command) || command.input.Prefix !== 'db/ltx/') return;
    done = true;
    await newClient(s3, 2n).registerGeneration(2n);
    put(s3, level, minTXID, maxTXID, 1n);
  };
}

test('ltxFilesAbove leaves out a file which a fence recorded during the listing hides', async () => {
  const s3 = new MemoryS3();
  const old = newClient(s3, 1n);
  await old.registerGeneration(1n);
  await write(old, 0, 1n);

  const reader = newClient(s3);
  supersedeDuringListing(s3, 5, 2n, 2n);
  assert.deepEqual(names(await reader.ltxFilesAbove({ after: 0n, useMetadata: false })), ['0/1-1']);
  assert.ok(s3.objects.has(keyOf(5, 2n, 2n)));
});

/**
 * During every listing, of all the levels or of one, another generation
 * registers with its fence at TXID 1, and a delayed upload of the generation
 * before it lands at TXID 2: a file which that fence hides.
 */
function keepSuperseding(s3: MemoryS3, counts: { fences: number; lists: number }): void {
  let generation = 1n;
  s3.onSend = (command) => {
    if (command instanceof GetObjectCommand && command.input.Key === `db/${GenerationObjectName}`) counts.fences++;
    if (!(command instanceof ListObjectsV2Command)) return;
    counts.lists++;
    generation++;
    putGenerationObject(s3, generation, [{ generation, txid: 1n }]);
    put(s3, 0, 2n, 2n, generation - 1n);
  };
}

test('ltxFilesAbove returns no file when the generation object changes during every listing', async () => {
  const s3 = new MemoryS3();
  const old = newClient(s3, 1n);
  await old.registerGeneration(1n);
  await write(old, 0, 1n);

  const reader = newClient(s3);
  const counts = { fences: 0, lists: 0 };
  keepSuperseding(s3, counts);
  // Whatever it tries, the hidden file is never returned: the listing fails, and can be retried
  await assert.rejects(reader.ltxFilesAbove({ after: 0n, useMetadata: false }), { code: 'ERR_REPLICA_CHANGING', attempts: 5 });
  // Five listings of two reads each, and none which is not checked afterwards
  assert.deepEqual(counts, { fences: 5 * 2, lists: 5 });

  // Once the generations settle, the same call lists, without the hidden file
  s3.onSend = null;
  assert.deepEqual(names(await reader.ltxFilesAbove({ after: 0n, useMetadata: false })), ['0/1-1']);
  assert.ok(s3.objects.has(keyOf(0, 2n, 2n)));
});

test('maxTXID returns no position when the generation object changes during every scan', async () => {
  const s3 = new MemoryS3();
  const old = newClient(s3, 1n);
  await old.registerGeneration(1n);
  await write(old, 0, 1n);

  const reader = newClient(s3);
  const counts = { fences: 0, lists: 0 };
  keepSuperseding(s3, counts);
  await assert.rejects(reader.maxTXID(), { code: 'ERR_REPLICA_CHANGING' });
  assert.deepEqual(counts, { fences: 5 * 2, lists: 5 });
  s3.onSend = null;
  assert.equal(await reader.maxTXID(), 1n);
});

test('a restore plan and a follow poll fail, to be retried, when the generation object changes during every listing', async (t) => {
  const s3 = new MemoryS3();
  await replicated(t, s3, 0, 1);
  const out = target();
  const follower = new Replica(out, newClient(s3));
  t.after(() => follower.close());
  const collect = (currentMax: bigint): Promise<FileInfo[]> =>
    (follower as unknown as { collectFollowBatch(currentMax: bigint): Promise<FileInfo[]> }).collectFollowBatch(currentMax);

  // The fences of generation 0 hide nothing: only the generation object changes, during every listing
  let flip = false;
  s3.onSend = (command) => {
    if (!(command instanceof ListObjectsV2Command) || command.input.Prefix !== 'db/ltx/') return;
    flip = !flip;
    putGenerationObject(s3, 1n, flip ? [{ generation: 0n, txid: 0n }, { generation: 1n, txid: 0n }] : [{ generation: 1n, txid: 0n }]);
  };
  await assert.rejects(calcRestorePlan(newClient(s3), 0n), { code: 'ERR_REPLICA_CHANGING' });
  await assert.rejects(collect(0n), { code: 'ERR_REPLICA_CHANGING' });
  s3.onSend = null;
  assert.deepEqual(names(await calcRestorePlan(newClient(s3), 0n)), ['0/2-2', '9/1-1']);
  assert.deepEqual(names(await collect(1n)), ['0/2-2']);
});

test('follow retries while the generation object keeps changing, and skips nothing', async (t) => {
  const s3 = new MemoryS3();
  const { rows } = await replicated(t, s3, 1, 2);
  const out = target();
  const follower = new Replica(out, newClient(s3));
  t.after(() => follower.close());

  // The generation object changes during the first 12 listings of all the levels: the initial restore, then polls
  let listings = 0;
  s3.onSend = (command) => {
    if (!(command instanceof ListObjectsV2Command) || command.input.Prefix !== 'db/ltx/') return;
    listings++;
    if (listings > 12) return;
    const fences: GenerationFence[] = [{ generation: 1n, txid: 0n }];
    if (listings % 2 === 1) fences.unshift({ generation: 0n, txid: 0n });
    putGenerationObject(s3, 1n, fences);
  };
  const ac = new AbortController();
  const pending = follower.follow({ outputPath: out, intervalMs: 2, signal: ac.signal });
  const deadline = Date.now() + 5000;
  for (;;) {
    let applied = 0;
    try {
      // The sidecar is written once the initial restore is applied
      if (existsSync(`${out}-txid`)) applied = rowsOf(out);
    } catch (err) {
      t.diagnostic(`follower not readable yet: ${String(err)}`);
    }
    if (applied === rows && listings > 12) break;
    assert.ok(Date.now() < deadline, 'the follower did not catch up');
    await sleep(10);
  }
  ac.abort();
  await pending;
  assert.equal(rowsOf(out), rows);
});

/** A database replicated to S3 by one owner, with a snapshot followed by level-0 files. */
async function replicated(t: { after(fn: () => void): void }, s3: MemoryS3, before: number, after: number): Promise<{ rows: number }> {
  const source = createWALDB(['a']);
  const client = newClient(s3, 1n);
  await client.registerGeneration(1n);
  const replica = new Replica(source.path, client);
  t.after(() => replica.close());
  t.after(() => source.close());
  const insert = source.db.prepare('INSERT INTO t (name) VALUES (?)');
  let rows = 1;
  assert.ok(await replica.sync());
  for (let i = 0; i < before; i++) {
    insert.run(`before-${i}`);
    rows++;
    assert.ok(await replica.sync());
  }
  assert.ok(await replica.snapshot());
  for (let i = 0; i < after; i++) {
    insert.run(`after-${i}`);
    rows++;
    assert.ok(await replica.sync());
  }
  return { rows };
}

function target(): string {
  return join(mkdtempSync(join(tmpdir(), 'sqlite-js-stream-s3-')), 'restored.db');
}

/** The rows of a database which exists: opening it otherwise would create it, empty. */
function rowsOf(path: string): number {
  const db = new DatabaseSync(path, { readOnly: true });
  try {
    return (db.prepare('SELECT count(*) AS n FROM t').get() as { n: number }).n;
  } finally {
    db.close();
  }
}

test('the plan of the latest restore lists twice, and asks for the generation of the files above the snapshot', async (t) => {
  const s3 = new MemoryS3();
  const { rows } = await replicated(t, s3, 12, 3);

  // Level by level, as a restore to a point in time still does: every file of every level
  const reference = newClient(s3);
  let counts = count(s3);
  const byLevel = await calcRestorePlan(reference, 16n);
  assert.deepEqual(counts, { fences: levels.length, lists: levels.length, heads: 17 });

  const client = newClient(s3);
  counts = count(s3);
  const plan = await calcRestorePlan(client, 0n);
  // The snapshot level, then the other ones at once: the snapshot and the 3 files after it
  assert.deepEqual(counts, { fences: 3, lists: 2, heads: 4 });
  assert.deepEqual(names(plan), ['0/14-14', '0/15-15', '0/16-16', '9/1-13']);
  assert.deepEqual(plan, byLevel);

  const out = target();
  const replica = new Replica(out, newClient(s3));
  t.after(() => replica.close());
  await replica.restore({ outputPath: out });
  assert.equal(rowsOf(out), rows);
});

test('the plan of the latest restore leaves out a file which a fence recorded during the listing hides', async (t) => {
  const s3 = new MemoryS3();
  await replicated(t, s3, 2, 1);
  const visible = names(await calcRestorePlan(newClient(s3), 0n));
  assert.deepEqual(visible, ['0/4-4', '9/1-3']);

  // A new owner registers (fence at TXID 4) while the levels are listed, then an upload of the old one lands
  let done = false;
  s3.onSend = async (command) => {
    if (done || !(command instanceof ListObjectsV2Command) || command.input.Prefix !== 'db/ltx/') return;
    done = true;
    await newClient(s3, 2n).registerGeneration(2n);
    put(s3, 0, 5n, 5n, 1n);
  };
  assert.deepEqual(names(await calcRestorePlan(newClient(s3), 0n)), visible);
  assert.ok(done);
  assert.ok(s3.objects.has(keyOf(0, 5n, 5n)));
});

test('a follow poll lists once, and leaves out a file which a fence recorded during the listing hides', async (t) => {
  const s3 = new MemoryS3();
  await replicated(t, s3, 2, 2);
  const out = target();
  const follower = new Replica(out, newClient(s3));
  t.after(() => follower.close());
  const collect = (currentMax: bigint): Promise<FileInfo[]> =>
    (follower as unknown as { collectFollowBatch(currentMax: bigint): Promise<FileInfo[]> }).collectFollowBatch(currentMax);

  // Warm, as a follower which polls: before, one read of the fences and one listing for each level
  assert.deepEqual(names(await collect(3n)), ['0/4-4', '0/5-5']);
  const counts = count(s3);
  assert.deepEqual(names(await collect(3n)), ['0/4-4', '0/5-5']);
  assert.deepEqual(counts, { fences: 2, lists: 1, heads: 0 });
  assert.deepEqual(names(await collect(5n)), []);
  assert.deepEqual(counts, { fences: 4, lists: 2, heads: 0 });

  // A new owner registers (fence at TXID 5) during a poll, then an upload of the old one lands
  let done = false;
  s3.onSend = async (command) => {
    if (done || !(command instanceof ListObjectsV2Command) || command.input.Prefix !== 'db/ltx/') return;
    done = true;
    await newClient(s3, 2n).registerGeneration(2n);
    put(s3, 0, 6n, 6n, 1n);
  };
  assert.deepEqual(names(await collect(4n)), ['0/5-5']);
  assert.ok(done);
});

test('follow applies the files of the replica through the listing of all the levels', async (t) => {
  const s3 = new MemoryS3();
  const source = createWALDB(['a']);
  const client = newClient(s3, 1n);
  await client.registerGeneration(1n);
  const writer = new Replica(source.path, client);
  t.after(() => writer.close());
  t.after(() => source.close());
  assert.ok(await writer.sync());

  const out = target();
  const follower = new Replica(out, newClient(s3));
  t.after(() => follower.close());
  const ac = new AbortController();
  const pending = follower.follow({ outputPath: out, intervalMs: 5, signal: ac.signal });
  const insert = source.db.prepare('INSERT INTO t (name) VALUES (?)');
  for (let i = 0; i < 3; i++) {
    insert.run(`row-${i}`);
    assert.ok(await writer.sync());
  }
  // An upload of a writer superseded at TXID 4 never reaches the follower
  await newClient(s3, 2n).registerGeneration(2n);
  put(s3, 0, 5n, 5n, 1n);

  const deadline = Date.now() + 5000;
  for (;;) {
    let applied = 0;
    try {
      // The sidecar is written once the initial restore is applied
      if (existsSync(`${out}-txid`)) applied = rowsOf(out);
    } catch (err) {
      t.diagnostic(`follower not readable yet: ${String(err)}`);
    }
    if (applied === 4) break;
    assert.ok(Date.now() < deadline, 'the follower did not catch up');
    await sleep(10);
  }
  ac.abort();
  await pending;
  assert.equal(rowsOf(out), 4);

  // Resuming checks the saved TXID against the position: two reads of the fences and one listing
  const counts = count(s3);
  const validate = (saved: bigint): Promise<void> =>
    (follower as unknown as { validateResumePoint(saved: bigint, out: string, txid: string): Promise<void> }).validateResumePoint(saved, out, `${out}-txid`);
  await validate(4n);
  assert.deepEqual({ fences: counts.fences, lists: counts.lists }, { fences: 2, lists: 1 });
  // The hidden upload is not the latest TXID of the replica
  await assert.rejects(validate(5n), { code: 'ERR_FOLLOW_AHEAD_OF_LATEST' });
});

test('resuming a follow ignores a file which a fence recorded during the scan hides', async (t) => {
  const s3 = new MemoryS3();
  const old = newClient(s3, 1n);
  await old.registerGeneration(1n);
  await write(old, 0, 1n);
  const out = target();
  const follower = new Replica(out, newClient(s3));
  t.after(() => follower.close());
  const validate = (saved: bigint): Promise<void> =>
    (follower as unknown as { validateResumePoint(saved: bigint, out: string, txid: string): Promise<void> }).validateResumePoint(saved, out, `${out}-txid`);

  supersedeDuringListing(s3, 5, 2n, 2n);
  await assert.rejects(validate(2n), { code: 'ERR_FOLLOW_AHEAD_OF_LATEST' });
});

// Against a real S3-compatible store when S3_ENDPOINT is set, as CI does: real pages of 1000 objects

const endpoint = process.env.S3_ENDPOINT;
const bucket = process.env.S3_BUCKET ?? 'sqlite-js-stream-tests';

test('a real store: the position and the listing of more than a page of files', { skip: endpoint ? false : 'S3_ENDPOINT is not set' }, async (t) => {
  const real = new S3Client({ endpoint, forcePathStyle: true, region: process.env.AWS_REGION ?? 'us-east-1' });
  const prefix = `activation/${process.pid}-${Date.now().toString(36)}`;
  t.after(async () => {
    await S3ReplicaClient.deletePrefix({ bucket, prefix, client: real });
    real.destroy();
  });
  const counts = { fences: 0, lists: 0, heads: 0 };
  const counting: S3ClientLike = {
    send(command) {
      if (command instanceof GetObjectCommand && command.input.Key === `${prefix}/${GenerationObjectName}`) counts.fences++;
      if (command instanceof ListObjectsV2Command) counts.lists++;
      if (command instanceof HeadObjectCommand) counts.heads++;
      return real.send(command);
    },
  };
  const reset = (): void => {
    counts.fences = 0;
    counts.lists = 0;
    counts.heads = 0;
  };
  const client = (generation: bigint | null = null): S3ReplicaClient => new S3ReplicaClient({ bucket, prefix, client: counting, generation, generationInKey: false });

  const owner = client(1n);
  assert.equal(await owner.registerGeneration(1n), 0n);
  // 1100 files of the owner at level 0, 32 uploads at a time, then a snapshot of the first 1090
  const upload = async (level: number, minTXID: bigint, maxTXID: bigint, generation: bigint): Promise<void> => {
    await real.send(
      new PutObjectCommand({
        Bucket: bucket,
        Key: `${prefix}/ltx/${level}/${formatFilename(minTXID, maxTXID)}`,
        Body: makeBody(minTXID, maxTXID),
        Metadata: { 'ltx-generation': generation.toString() },
      }),
    );
  };
  let next = 1n;
  const worker = async (): Promise<void> => {
    while (next <= 1100n) {
      const txID = next++;
      await upload(0, txID, txID, 1n);
    }
  };
  const workers: Promise<void>[] = [];
  for (let i = 0; i < 32; i++) workers.push(worker());
  await Promise.all(workers);
  await upload(SnapshotLevel, 1n, 1090n, 1n);

  const second = client(2n);
  reset();
  assert.equal(await second.registerGeneration(2n), 1100n);
  // 1101 objects: two pages, and the generation of the highest file of each
  assert.deepEqual(counts, { fences: 3, lists: 2, heads: 2 });
  // Uploads of the first owner which land after the fence
  await upload(0, 1101n, 1101n, 1n);
  await upload(2, 1n, 1200n, 1n);

  const reader = client();
  reset();
  assert.equal(await reader.maxTXID(), 1100n);
  // The highest file of the first page, then the hidden compaction, then the hidden upload with the file below it
  assert.deepEqual(counts, { fences: 2, lists: 2, heads: 4 });

  const fresh = client();
  reset();
  const above = await fresh.ltxFilesAbove({ after: 1090n, maxLevel: SnapshotLevel - 1, useMetadata: false });
  // The 10 files after the snapshot, and the 2 hidden ones
  assert.deepEqual(counts, { fences: 2, lists: 2, heads: 12 });
  const expected: string[] = [];
  for (let txID = 1091n; txID <= 1100n; txID++) expected.push(`0/${txID}-${txID}`);
  assert.deepEqual(names(above), expected.sort());

  const each: FileInfo[] = [];
  for (const level of levels) {
    for await (const info of fresh.ltxFiles({ level, seek: 0n, useMetadata: false })) each.push(info);
  }
  assert.equal(each.length, 1101);
  assert.deepEqual(await fresh.ltxFilesAbove({ after: 0n, useMetadata: false }), each);
});
