import { test } from 'node:test';
import assert from 'node:assert/strict';
import { buffer } from 'node:stream/consumers';
import {
  DeleteObjectsCommand,
  GetObjectCommand,
  HeadObjectCommand,
  ListObjectsV2Command,
  PutObjectCommand,
} from '@aws-sdk/client-s3';

import { ErrGenerationSuperseded, marshalHeader, type FileInfo, type Header } from '@platformatic/sqlite-js-stream';

import { GenerationObjectName, S3ReplicaClient } from '../src/index.ts';
import { MemoryS3 } from './helpers/memory-s3.ts';

function makeBody(txID: bigint, mark: number): Uint8Array {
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
  const head = marshalHeader(hdr);
  const out = new Uint8Array(head.length + 1);
  out.set(head);
  out[head.length] = mark;
  return out;
}

async function* iter(body: Uint8Array): AsyncIterable<Uint8Array> {
  yield body;
}

function write(client: S3ReplicaClient, txid: bigint, mark = 0, level = 0): Promise<FileInfo> {
  return client.writeLtxFile({ level, minTXID: txid, maxTXID: txid }, iter(makeBody(txid, mark)));
}

async function listed(client: S3ReplicaClient, level = 0): Promise<bigint[]> {
  const out: bigint[] = [];
  for await (const info of client.ltxFiles({ level, seek: 0n, useMetadata: false })) out.push(info.maxTXID);
  return out;
}

/** The last byte of the file of a TXID, which tells who wrote it. */
async function mark(client: S3ReplicaClient, txid: bigint): Promise<number> {
  const body = await buffer(await client.openLtxFile({ level: 0, minTXID: txid, maxTXID: txid, offset: 0, size: 0 }));
  return body[body.length - 1];
}

function hex(n: bigint): string {
  return n.toString(16).padStart(16, '0');
}

function plainKey(txid: bigint, level = 0): string {
  return `b/db/ltx/${level}/${hex(txid)}-${hex(txid)}.ltx`;
}

function generationKey(txid: bigint, generation: bigint): string {
  return `b/db/ltx/0/${hex(txid)}-${hex(txid)}.g${hex(generation)}.ltx`;
}

function setup(): {
  s3: MemoryS3;
  client: (generation: bigint | null, generationInKey?: boolean) => S3ReplicaClient;
  sent: () => unknown[];
} {
  const s3 = new MemoryS3();
  let commands: unknown[] = [];
  s3.onSend = (command) => {
    commands.push(command);
  };
  return {
    s3,
    client: (generation, generationInKey = true) =>
      new S3ReplicaClient({ bucket: 'b', prefix: 'db', client: s3, generation, generationInKey }),
    sent: () => {
      const out = commands;
      commands = [];
      return out;
    },
  };
}

function count(commands: unknown[], type: abstract new (...args: never[]) => unknown): number {
  let n = 0;
  for (const command of commands) {
    if (command instanceof type) n++;
  }
  return n;
}

test('a level-0 file is written under a key with its generation, with no condition', async () => {
  const { s3, client, sent } = setup();
  const writer = client(null);
  await writer.registerGeneration(3n);
  sent();

  const info = await write(writer, 1n);

  assert.deepEqual([info.level, info.minTXID, info.maxTXID], [0, 1n, 1n]);
  assert.equal(s3.objects.has(plainKey(1n)), false);
  // The name says the generation: the object carries no metadata
  assert.deepEqual(s3.objects.get(generationKey(1n, 3n))?.metadata, {});

  // The upload, then the look at the generation which acknowledges it: nothing else.
  const commands = sent();
  assert.equal(commands.length, 2);
  const put = commands[0];
  assert.ok(put instanceof PutObjectCommand);
  assert.equal(put.input.IfNoneMatch, undefined);
  assert.equal(put.input.IfMatch, undefined);
  const get = commands[1];
  assert.ok(get instanceof GetObjectCommand);
  assert.equal(get.input.Key, `db/${GenerationObjectName}`);
});

test('a file written again by its generation replaces itself', async () => {
  const { client } = setup();
  const writer = client(null);
  await writer.registerGeneration(3n);
  await write(writer, 1n, 7);
  await write(writer, 1n, 7);
  assert.deepEqual(await listed(writer), [1n]);
  assert.equal(await mark(writer, 1n), 7);
});

test('the files of the other levels keep their names and their conditional writes', async () => {
  const { s3, client, sent } = setup();
  const writer = client(null);
  await writer.registerGeneration(3n);
  sent();

  await write(writer, 1n, 0, 1);

  assert.equal(s3.objects.get(plainKey(1n, 1))?.metadata['ltx-generation'], '3');
  const put = sent()[0];
  assert.ok(put instanceof PutObjectCommand);
  assert.equal(put.input.IfNoneMatch, '*');
});

test('an unfenced client keeps the plain names', async () => {
  const { s3, client } = setup();
  await write(client(null), 1n);
  assert.equal(s3.objects.has(plainKey(1n)), true);
});

test('an upload of a superseded writer which lands after the takeover does not touch the file of the new one', async () => {
  const { s3, client } = setup();
  const old = client(null);
  await old.registerGeneration(1n);
  await write(old, 1n, 1);

  const next = client(null);
  assert.equal(await next.registerGeneration(2n), 1n);
  await write(next, 2n, 2);

  // The old writer did not look at the generation yet: its upload of the same TXID lands, under its own key.
  await assert.rejects(write(old, 2n, 1), ErrGenerationSuperseded);
  assert.equal(s3.objects.has(generationKey(2n, 1n)), true);
  assert.equal(s3.objects.has(generationKey(2n, 2n)), true);

  // Every reader gets the file of the new writer: the one which listed, and one which did not.
  assert.deepEqual(await listed(next), [1n, 2n]);
  assert.equal(await mark(next, 2n), 2);
  const reader = client(null, false);
  assert.equal(await mark(reader, 2n), 2);
  assert.deepEqual(await listed(reader), [1n, 2n]);
  assert.equal(await reader.maxTXID(), 2n);

  // And the old writer stays out.
  await assert.rejects(write(old, 3n, 1), ErrGenerationSuperseded);
});

test('an upload of a superseded writer which lands before the file of the new one stays hidden', async () => {
  const { s3, client } = setup();
  const old = client(null);
  await old.registerGeneration(1n);
  await write(old, 1n, 1);
  const next = client(null);
  await next.registerGeneration(2n);

  await assert.rejects(write(old, 2n, 1), ErrGenerationSuperseded);
  assert.deepEqual(await listed(next), [1n]);
  await write(next, 2n, 2);

  assert.equal(s3.objects.size, 4); // the two files of the TXID, the first one, the generation object
  assert.equal(await mark(client(null, false), 2n), 2);
  assert.deepEqual(await listed(client(null, false)), [1n, 2n]);
});

test('a listing reads the generation of a file from its name, without a HeadObject', async () => {
  const { client, sent } = setup();
  const first = client(null);
  await first.registerGeneration(1n);
  await write(first, 1n);
  const second = client(null);
  await second.registerGeneration(2n);
  await write(second, 2n);
  await write(second, 3n);
  sent();

  const reader = client(null, false);
  assert.deepEqual(await listed(reader), [1n, 2n, 3n]);
  assert.equal(await reader.maxTXID(), 3n);
  assert.equal((await reader.ltxFilesAbove({ after: 1n, useMetadata: false })).length, 2);
  assert.equal(count(sent(), HeadObjectCommand), 0);
});

test('plain names and names with a generation live in one replica', async () => {
  const { s3, client, sent } = setup();
  // A writer without the option, then one with it, then one without again.
  const first = client(null, false);
  await first.registerGeneration(1n);
  await write(first, 1n, 1);
  const second = client(null, true);
  assert.equal(await second.registerGeneration(2n), 1n);
  await write(second, 2n, 2);
  // A late upload of the first writer, under the plain name of the TXID the second one wrote.
  await assert.rejects(write(first, 2n, 1), ErrGenerationSuperseded);
  assert.equal(s3.objects.has(plainKey(2n)), true);
  const third = client(null, false);
  assert.equal(await third.registerGeneration(3n), 2n);
  await write(third, 3n, 3);

  const reader = client(null, false);
  assert.deepEqual(await listed(reader), [1n, 2n, 3n]);
  assert.deepEqual([await mark(reader, 1n), await mark(reader, 2n), await mark(reader, 3n)], [1, 2, 3]);
  // A reader which did not list finds the file of each TXID too, the hidden one of TXID 2 left aside.
  const cold = client(null, false);
  assert.deepEqual([await mark(cold, 2n), await mark(cold, 3n), await mark(cold, 1n)], [2, 3, 1]);

  // Once it knows where a file is, a read is one request.
  sent();
  await mark(cold, 2n);
  const again = sent();
  assert.equal(again.length, 1);
  assert.ok(again[0] instanceof GetObjectCommand);
});

test('deleteLtxFiles deletes the file which is part of the replica, wherever it is', async () => {
  const { s3, client, sent } = setup();
  const old = client(null);
  await old.registerGeneration(1n);
  await write(old, 1n, 1);
  const writer = client(null);
  await writer.registerGeneration(2n);
  await write(writer, 2n, 2);
  await assert.rejects(write(old, 2n, 1), ErrGenerationSuperseded);

  const infos: FileInfo[] = [];
  for await (const info of writer.ltxFiles({ level: 0, seek: 0n, useMetadata: false })) infos.push(info);
  sent();
  await writer.deleteLtxFiles(infos);

  // The files were just listed: no request looks for them.
  assert.equal(count(sent(), ListObjectsV2Command), 0);
  assert.equal(s3.objects.has(generationKey(1n, 1n)), false);
  assert.equal(s3.objects.has(generationKey(2n, 2n)), false);
  // The file of the superseded writer was never part of the replica: it is left, as a hidden file always was.
  assert.equal(s3.objects.has(generationKey(2n, 1n)), true);
  assert.deepEqual(await listed(client(null, false)), []);

  // A client which did not list looks for the key first.
  await write(writer, 3n, 2);
  const cold = client(null);
  await cold.registerGeneration(2n);
  sent();
  await cold.deleteLtxFiles([{ level: 0, minTXID: 3n, maxTXID: 3n, size: 0, createdAt: 0 }]);
  const commands = sent();
  assert.equal(count(commands, ListObjectsV2Command), 1);
  assert.equal(count(commands, DeleteObjectsCommand), 1);
  assert.equal(s3.objects.has(generationKey(3n, 2n)), false);
});

test('a name with a generation is one of a level-0 file only', async () => {
  const { s3, client } = setup();
  const writer = client(null);
  await writer.registerGeneration(1n);
  await write(writer, 1n);
  s3.objects.set(`b/db/ltx/1/${hex(1n)}-${hex(1n)}.g${hex(1n)}.ltx`, {
    body: Buffer.from(makeBody(1n, 9)),
    metadata: {},
    lastModified: new Date(),
  });
  assert.deepEqual(await listed(writer, 1), []);
  assert.equal(await writer.maxTXID(), 1n);
});

test('the keys of the level-0 files are remembered in one cache, least recently used first out', async () => {
  const s3 = new MemoryS3();
  let lists = 0;
  s3.onSend = (command) => {
    if (command instanceof ListObjectsV2Command) lists++;
  };
  const client = (): S3ReplicaClient =>
    new S3ReplicaClient({ bucket: 'b', prefix: 'db', client: s3, generation: 1n, fileKeyCacheSize: 2 });
  const writer = client();
  await writer.registerGeneration(1n);
  for (const txid of [1n, 2n, 3n]) await write(writer, txid, Number(txid));

  // The last two files are remembered, the first one is looked for
  lists = 0;
  assert.equal(await mark(writer, 3n), 3);
  assert.equal(await mark(writer, 2n), 2);
  assert.equal(lists, 0);
  assert.equal(await mark(writer, 1n), 1);
  assert.equal(lists, 1);

  // Reading file 1 took the place of file 3, the least recently used
  lists = 0;
  assert.equal(await mark(writer, 2n), 2);
  assert.equal(lists, 0);
  assert.equal(await mark(writer, 3n), 3);
  assert.equal(lists, 1);

  // Another replica client with the same size shares the room, not the entries
  const other = client();
  lists = 0;
  assert.equal(await mark(other, 3n), 3);
  assert.equal(lists, 1);
  assert.equal(await mark(writer, 1n), 1);
  assert.equal(lists, 2);
});

test('fileKeyCacheSize must be a positive integer', () => {
  for (const fileKeyCacheSize of [0, -1, 1.5, Number.NaN]) {
    assert.throws(() => new S3ReplicaClient({ bucket: 'b', client: new MemoryS3(), fileKeyCacheSize }), RangeError);
  }
});
