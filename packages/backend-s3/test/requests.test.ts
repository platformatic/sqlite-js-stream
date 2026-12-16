import { test } from 'node:test';
import assert from 'node:assert/strict';
import { GetObjectCommand, HeadBucketCommand, ListObjectsV2Command } from '@aws-sdk/client-s3';

import { Replica, SnapshotLevel, marshalHeader, type Header } from '@platformatic/sqlite-js-stream';

import { GenerationObjectName, S3ReplicaClient } from '../src/index.ts';
import { MemoryS3 } from './helpers/memory-s3.ts';
import { createWALDB } from './helpers/db.ts';

// These tests count the requests of files under their plain names (generationInKey: false), whose generation is
// asked to the store.
const levels: number[] = [];
for (let level = 0; level <= SnapshotLevel; level++) levels.push(level);

function makeBody(txID: bigint): Uint8Array {
  const hdr: Header = {
    version: 3,
    flags: 0,
    pageSize: 4096,
    commit: 1,
    minTXID: txID,
    maxTXID: txID,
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

async function perLevel(client: S3ReplicaClient): Promise<string[]> {
  const out: string[] = [];
  for (const level of levels) {
    for await (const info of client.ltxFiles({ level, seek: 0n, useMetadata: false })) {
      out.push(`${info.level}/${info.minTXID}`);
    }
  }
  return out;
}

/** Counts the reads of the generation object, the listings and the bucket checks. */
function count(s3: MemoryS3, prefix: string): { fences: number; lists: number; heads: number } {
  const counts = { fences: 0, lists: 0, heads: 0 };
  s3.onSend = (command) => {
    if (command instanceof GetObjectCommand && command.input.Key === `${prefix}/${GenerationObjectName}`) counts.fences++;
    if (command instanceof ListObjectsV2Command) counts.lists++;
    if (command instanceof HeadBucketCommand) counts.heads++;
  };
  return counts;
}

test('maxTXID reads the fences twice, not once per level', async () => {
  const s3 = new MemoryS3();
  const old = new S3ReplicaClient({ bucket: 'b', prefix: 'db', client: s3, generation: 1n, generationInKey: false });
  await old.registerGeneration(1n);
  await write(old, 0, 1n);
  await write(old, 1, 1n);
  const writer = new S3ReplicaClient({ bucket: 'b', prefix: 'db', client: s3, generation: 2n, generationInKey: false });
  await writer.registerGeneration(2n); // fence at TXID 1
  await write(writer, 0, 2n);
  // Lands after the fence, from the superseded writer: not part of the replica.
  s3.objects.set('b/db/ltx/0/0000000000000003-0000000000000003.ltx', {
    body: Buffer.from(makeBody(3n)),
    metadata: { 'ltx-generation': '1' },
    lastModified: new Date(),
  });

  const reader = new S3ReplicaClient({ bucket: 'b', prefix: 'db', client: s3, generationInKey: false });
  const counts = count(s3, 'db');
  assert.equal(await reader.maxTXID(), 2n);
  // One read before the levels, one after them to check it did not change, and one listing for all the levels.
  assert.deepEqual(counts, { fences: 2, lists: 1, heads: 0 });

  // Listing level by level reads them for every level, and sees the same files.
  counts.fences = 0;
  assert.deepEqual(await perLevel(reader), ['0/1', '0/2', '1/1']);
  assert.equal(counts.fences, levels.length);
});

test('maxTXID does not keep the fences for the next call', async () => {
  const s3 = new MemoryS3();
  const old = new S3ReplicaClient({ bucket: 'b', prefix: 'db', client: s3, generation: 1n, generationInKey: false });
  await old.registerGeneration(1n);
  await write(old, 0, 1n);
  s3.objects.set('b/db/ltx/0/0000000000000002-0000000000000002.ltx', {
    body: Buffer.from(makeBody(2n)),
    metadata: { 'ltx-generation': '1' },
    lastModified: new Date(),
  });

  const reader = new S3ReplicaClient({ bucket: 'b', prefix: 'db', client: s3, generationInKey: false });
  const counts = count(s3, 'db');
  assert.equal(await reader.maxTXID(), 2n);
  assert.equal(counts.fences, 2);

  // A fence below the second file, recorded between the two calls.
  s3.objects.set(`b/db/${GenerationObjectName}`, {
    body: Buffer.from(
      JSON.stringify({ generation: '2', fences: [{ generation: '1', txid: '0' }, { generation: '2', txid: '1' }] }),
    ),
    metadata: {},
    lastModified: new Date(),
  });

  const again = count(s3, 'db');
  assert.equal(await reader.maxTXID(), 1n);
  assert.equal(again.fences, 2);
});

/**
 * When the listing of the levels is first sent, a new owner registers
 * generation 2 (fence at TXID 1), and a delayed upload of the old owner then
 * lands at level 5, above the fence.
 */
function supersedeDuringScan(s3: MemoryS3): void {
  let done = false;
  s3.onSend = async (command) => {
    if (done || !(command instanceof ListObjectsV2Command) || command.input.Prefix !== 'db/ltx/') return;
    done = true;
    const owner = new S3ReplicaClient({ bucket: 'b', prefix: 'db', client: s3, generation: 2n, generationInKey: false });
    await owner.registerGeneration(2n);
    s3.objects.set('b/db/ltx/5/0000000000000002-0000000000000002.ltx', {
      body: Buffer.from(makeBody(2n)),
      metadata: { 'ltx-generation': '1' },
      lastModified: new Date(),
    });
  };
}

test('maxTXID ignores a file which a fence recorded during the scan hides', async () => {
  const s3 = new MemoryS3();
  const old = new S3ReplicaClient({ bucket: 'b', prefix: 'db', client: s3, generation: 1n, generationInKey: false });
  await old.registerGeneration(1n);
  await write(old, 0, 1n);

  const reader = new S3ReplicaClient({ bucket: 'b', prefix: 'db', client: s3, generationInKey: false });
  supersedeDuringScan(s3);
  assert.equal(await reader.maxTXID(), 1n);
  assert.deepEqual((await reader.getGenerationState())?.fences.at(-1), { generation: 2n, txid: 1n });
  assert.ok(s3.objects.has('b/db/ltx/5/0000000000000002-0000000000000002.ltx'));
});

test('Replica.calcPos ignores a file which a fence recorded during the scan hides', async (t) => {
  const source = createWALDB(['a']);
  const s3 = new MemoryS3();
  const old = new S3ReplicaClient({ bucket: 'b', prefix: 'db', client: s3, generation: 1n, generationInKey: false });
  await old.registerGeneration(1n);
  await write(old, 0, 1n);

  const replica = new Replica(source.path, new S3ReplicaClient({ bucket: 'b', prefix: 'db', client: s3, generationInKey: false }));
  t.after(() => replica.close());
  t.after(() => source.close());
  supersedeDuringScan(s3);
  assert.equal(await replica.calcPos(), 1n);
});

test('maxTXID fails, to be retried, when the generation object keeps changing', async () => {
  const s3 = new MemoryS3();
  const old = new S3ReplicaClient({ bucket: 'b', prefix: 'db', client: s3, generation: 1n, generationInKey: false });
  await old.registerGeneration(1n);
  await write(old, 0, 1n);
  await write(old, 4, 2n);

  const reader = new S3ReplicaClient({ bucket: 'b', prefix: 'db', client: s3, generationInKey: false });
  const counts = { fences: 0, lists: 0 };
  let generation = 1;
  s3.onSend = (command) => {
    if (command instanceof GetObjectCommand && command.input.Key === `db/${GenerationObjectName}`) counts.fences++;
    if (!(command instanceof ListObjectsV2Command)) return;
    counts.lists++;
    // Another generation registers during every scan, with a fence above all the files.
    generation++;
    s3.objects.set(`b/db/${GenerationObjectName}`, {
      body: Buffer.from(JSON.stringify({ generation: String(generation), fences: [{ generation: String(generation), txid: '9' }] })),
      metadata: {},
      lastModified: new Date(),
    });
  };
  await assert.rejects(reader.maxTXID(), { code: 'ERR_REPLICA_CHANGING' });
  // Five scans of two reads and one listing each, and no scan which is not checked afterwards.
  assert.deepEqual(counts, { fences: 5 * 2, lists: 5 });
  s3.onSend = null;
  assert.equal(await reader.maxTXID(), 2n);
});

test('registerGeneration reads the fences once to find the latest TXID', async () => {
  const s3 = new MemoryS3();
  const first = new S3ReplicaClient({ bucket: 'b', prefix: 'db', client: s3, generation: 1n, generationInKey: false });
  await first.registerGeneration(1n);
  await write(first, 0, 1n);
  await write(first, 2, 2n);

  const writer = new S3ReplicaClient({ bucket: 'b', prefix: 'db', client: s3, generation: 2n, generationInKey: false });
  const counts = count(s3, 'db');
  await writer.registerGeneration(2n);
  // One read to raise the generation, one for the scan, one to record the fence.
  assert.deepEqual(counts, { fences: 3, lists: 1, heads: 0 });
  assert.deepEqual((await writer.getGenerationState())?.fences.at(-1), { generation: 2n, txid: 2n });
});

test('Replica.calcPos reads the fences twice, not once per level', async (t) => {
  const source = createWALDB(['a']);
  const s3 = new MemoryS3();
  const client = new S3ReplicaClient({ bucket: 'b', prefix: 'db', client: s3, generationInKey: false });
  const replica = new Replica(source.path, client);
  t.after(() => replica.close());
  t.after(() => source.close());
  await write(client, 0, 1n);
  await write(client, 3, 2n);

  const counts = count(s3, 'db');
  assert.equal(await replica.calcPos(), 2n);
  assert.deepEqual(counts, { fences: 2, lists: 1, heads: 0 });
});

test('the bucket is checked once for several syncs', async (t) => {
  const source = createWALDB(['a']);
  const s3 = new MemoryS3();
  const client = new S3ReplicaClient({ bucket: 'b', prefix: 'db', client: s3, generationInKey: false });
  const replica = new Replica(source.path, client);
  t.after(() => replica.close());
  t.after(() => source.close());

  const counts = count(s3, 'db');
  const insert = source.db.prepare('INSERT INTO t (name) VALUES (?)');
  for (let i = 0; i < 5; i++) {
    insert.run(`row-${i}`);
    assert.ok(await replica.sync());
  }
  assert.equal(counts.heads, 1);
  assert.equal(await replica.calcPos(), 5n);
});

test('init shares one bucket check between calls which overlap', async () => {
  const s3 = new MemoryS3();
  const client = new S3ReplicaClient({ bucket: 'b', client: s3 });
  const counts = count(s3, '');
  await Promise.all([client.init(), client.init(), client.init()]);
  await client.init();
  assert.equal(counts.heads, 1);
});

test('init checks the bucket again after a check that failed', async () => {
  const s3 = new MemoryS3();
  const client = new S3ReplicaClient({ bucket: 'b', client: s3 });
  let heads = 0;
  let fail = true;
  s3.onSend = (command) => {
    if (!(command instanceof HeadBucketCommand)) return;
    heads++;
    if (fail) throw new Error('unreachable');
  };

  await Promise.all([client.init(), client.init()]);
  assert.equal(heads, 1);
  await client.init();
  assert.equal(heads, 2);

  fail = false;
  await client.init();
  assert.equal(heads, 3);
  await client.init();
  assert.equal(heads, 3);
});
