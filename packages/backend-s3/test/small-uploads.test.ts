// The small form of a level-0 upload: no metadata under a name with the generation, and the file compressed when
// that makes the object a small one.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { randomBytes } from 'node:crypto';
import { once } from 'node:events';
import { PassThrough, Readable } from 'node:stream';
import { buffer } from 'node:stream/consumers';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import { inflateSync } from 'node:zlib';
import { GetObjectCommand, ListObjectsV2Command } from '@aws-sdk/client-s3';

import {
  fetchLtxHeader,
  fetchPage,
  fetchPageIndex,
  marshalHeader,
  readLtxBytes,
  Replica,
  type FileInfo,
  type Header,
} from '@platformatic/sqlite-js-stream';

import {
  S3ReplicaClient,
  MAX_SMALL_OBJECT_LIMIT,
  SMALL_OBJECT_LIMIT,
  SMALL_UPLOAD_MAX_FILE_SIZE,
  type S3ReplicaClientOptions,
} from '../src/index.ts';
import { MemoryS3 } from './helpers/memory-s3.ts';
import { createWALDB } from './helpers/db.ts';

/** An LTX header followed by `tail`: a header is 100 bytes, most of them zeros. */
function makeBody(txID: bigint, tail: Uint8Array): Uint8Array {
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
  const out = new Uint8Array(head.length + tail.length);
  out.set(head);
  out.set(tail, head.length);
  return out;
}

/** A tail which compresses, as the page of a small write does. */
function smallTail(): Uint8Array {
  const tail = new Uint8Array(93);
  tail.set(randomBytes(30), 20);
  return tail;
}

/** Whether an object holds its file compressed: a zlib stream, where an LTX file starts with `LTX1`. */
function isCompressed(body: Uint8Array): boolean {
  return body[0] === 0x78 && Buffer.from(body.subarray(0, 4)).toString() !== 'LTX1';
}

async function* iter(body: Uint8Array): AsyncIterable<Uint8Array> {
  yield body;
}

function write(client: S3ReplicaClient, txid: bigint, body: Uint8Array): Promise<FileInfo> {
  return client.writeLtxFile({ level: 0, minTXID: txid, maxTXID: txid }, iter(body));
}

async function read(client: S3ReplicaClient, txid: bigint, offset = 0, size = 0, level = 0): Promise<Buffer> {
  return buffer(await client.openLtxFile({ level, minTXID: txid, maxTXID: txid, offset, size }));
}

function hex(n: bigint): string {
  return n.toString(16).padStart(16, '0');
}

function generationKey(txid: bigint, generation: bigint): string {
  return `b/db/ltx/0/${hex(txid)}-${hex(txid)}.g${hex(generation)}.ltx`;
}

function plainKey(txid: bigint, level = 0): string {
  return `b/db/ltx/${level}/${hex(txid)}-${hex(txid)}.ltx`;
}

function setup(): {
  s3: MemoryS3;
  client: (generation: bigint | null, opts?: Partial<S3ReplicaClientOptions>) => S3ReplicaClient;
  sent: () => unknown[];
} {
  const s3 = new MemoryS3();
  let commands: unknown[] = [];
  s3.onSend = (command) => {
    commands.push(command);
  };
  return {
    s3,
    client: (generation, opts = {}) => new S3ReplicaClient({ bucket: 'b', prefix: 'db', client: s3, generation, ...opts }),
    sent: () => {
      const out = commands;
      commands = [];
      return out;
    },
  };
}

test('the file of a small write is stored compressed, without metadata, as a small object', async () => {
  const { s3, client } = setup();
  const writer = client(null);
  await writer.registerGeneration(1n);
  const body = makeBody(1n, smallTail());
  assert.ok(body.length > SMALL_OBJECT_LIMIT);

  const info = await write(writer, 1n, body);

  const stored = s3.objects.get(generationKey(1n, 1n))!;
  assert.equal(info.size, stored.body.length);
  assert.ok(stored.body.length <= SMALL_OBJECT_LIMIT, `${stored.body.length} bytes`);
  assert.deepEqual(stored.metadata, {});
  assert.ok(isCompressed(stored.body));
  assert.deepEqual(inflateSync(stored.body), Buffer.from(body));
});

test('a compressed file is read whole or by ranges of the file, by its writer and by another client', async () => {
  const { client, sent } = setup();
  const writer = client(null);
  await writer.registerGeneration(1n);
  const body = Buffer.from(makeBody(1n, smallTail()));
  await write(writer, 1n, body);

  for (const reader of [writer, client(null)]) {
    assert.deepEqual(await read(reader, 1n), body);
    assert.deepEqual(await read(reader, 1n, 0, 100), body.subarray(0, 100));
    assert.deepEqual(await read(reader, 1n, 120, 30), body.subarray(120, 150));
    // An open range reads to the end of the file, a range past it is cut, and one which starts past it is empty
    assert.deepEqual(await read(reader, 1n, 150), body.subarray(150));
    assert.deepEqual(await read(reader, 1n, 180, 100), body.subarray(180));
    assert.deepEqual(await read(reader, 1n, body.length + 5, 10), Buffer.alloc(0));
    const header = await fetchLtxHeader(reader, { level: 0, minTXID: 1n, maxTXID: 1n, size: 0, createdAt: 0 });
    assert.equal(header.minTXID, 1n);
  }

  // A range of a file known to be a small object costs one request
  sent();
  await read(writer, 1n, 120, 30);
  const commands = sent();
  assert.equal(commands.length, 1);
  assert.ok(commands[0] instanceof GetObjectCommand);
  assert.equal(commands[0].input.Range, `bytes=0-${MAX_SMALL_OBJECT_LIMIT}`);
});

test('direct byte reads return the requested range of compressed and plain files', async () => {
  const { client, sent } = setup();
  const writer = client(null);
  await writer.registerGeneration(1n);
  const bodies = [makeBody(1n, smallTail()), makeBody(2n, randomBytes(MAX_SMALL_OBJECT_LIMIT * 2))];
  for (const [i, body] of bodies.entries()) {
    const txid = BigInt(i + 1);
    await write(writer, txid, body);
    const file = { level: 0, minTXID: txid, maxTXID: txid };
    sent();
    for (const [offset, size] of [[0, 0], [120, 30], [150, 0], [body.length - 5, 10], [body.length + 1, 10]]) {
      const bytes = await readLtxBytes(writer, { ...file, offset, size });
      assert.deepEqual(Buffer.from(bytes), Buffer.from(body.subarray(offset, size ? offset + size : undefined)));
      const commands = sent();
      if (offset < body.length) assert.equal(commands.length, 1);
      assert.ok(commands.every((command) => command instanceof GetObjectCommand));
    }
  }
});

test('a reader which lists the files reads the compressed ones', async () => {
  const { client } = setup();
  const writer = client(null);
  await writer.registerGeneration(1n);
  const bodies = [Buffer.from(makeBody(1n, smallTail())), Buffer.from(makeBody(2n, randomBytes(400)))];
  await write(writer, 1n, bodies[0]);
  await write(writer, 2n, bodies[1]);

  const reader = client(null);
  const listed: bigint[] = [];
  for await (const info of reader.ltxFiles({ level: 0, seek: 0n, useMetadata: false })) listed.push(info.maxTXID);

  assert.deepEqual(listed, [1n, 2n]);
  assert.deepEqual(await read(reader, 1n, 110, 20), bodies[0].subarray(110, 130));
  assert.deepEqual(await read(reader, 2n, 110, 20), bodies[1].subarray(110, 130));
  assert.deepEqual(await read(reader, 2n), bodies[1]);
});

test('a file which does not fit in a small object is stored as it is', async () => {
  const { s3, client, sent } = setup();
  const writer = client(null);
  await writer.registerGeneration(1n);
  const body = Buffer.from(makeBody(1n, randomBytes(400)));

  await write(writer, 1n, body);

  const stored = s3.objects.get(generationKey(1n, 1n))!;
  assert.deepEqual(stored.body, body);
  assert.deepEqual(stored.metadata, {});

  // A reader cannot tell it from a compressed one by its size: it is read whole, in one request
  sent();
  assert.deepEqual(await read(writer, 1n, 200, 50), body.subarray(200, 250));
  assert.equal(sent().length, 1);
});

test('the metadata of a file under its plain name counts towards the size of the object', async () => {
  const { s3, client } = setup();

  // Without fencing: the timestamp, 26 bytes of name and value
  const unfenced = client(null);
  const body = Buffer.from(makeBody(1n, smallTail()));
  await write(unfenced, 1n, body);
  const stored = s3.objects.get(plainKey(1n))!;
  assert.deepEqual(Object.keys(stored.metadata), ['ltx-timestamp']);
  assert.ok(stored.body.length + 26 <= SMALL_OBJECT_LIMIT);
  assert.ok(isCompressed(stored.body));
  assert.deepEqual(await read(unfenced, 1n), body);
  assert.deepEqual(await read(client(null), 1n, 100, 20), body.subarray(100, 120));

  // A file which fits compressed, but not with its metadata, is stored as it is
  const tail = new Uint8Array(200);
  tail.set(randomBytes(118), 10);
  const larger = Buffer.from(makeBody(2n, tail));
  await write(unfenced, 2n, larger);
  assert.deepEqual(s3.objects.get(plainKey(2n))!.body, larger);

  const fenced = client(null, { prefix: 'other' });
  await fenced.registerGeneration(1n);
  await write(fenced, 2n, larger);
  const key = `b/other/ltx/0/${hex(2n)}-${hex(2n)}.g${hex(1n)}.ltx`;
  assert.ok(isCompressed(s3.objects.get(key)!.body));
  assert.ok(s3.objects.get(key)!.body.length <= SMALL_OBJECT_LIMIT);
});

test('the files of the other levels are stored as they are', async () => {
  const { s3, client } = setup();
  const writer = client(null);
  await writer.registerGeneration(1n);
  const body = Buffer.from(makeBody(1n, smallTail()));

  await writer.writeLtxFile({ level: 1, minTXID: 1n, maxTXID: 1n }, iter(body));

  const stored = s3.objects.get(plainKey(1n, 1))!;
  assert.deepEqual(stored.body, body);
  assert.equal(stored.metadata['ltx-generation'], '1');
  assert.deepEqual(await read(writer, 1n, 100, 20, 1), body.subarray(100, 120));
});

test('smallUploads: false stores the files as they are, with their metadata, and still reads the compressed ones', async () => {
  const { s3, client } = setup();
  const writer = client(null);
  await writer.registerGeneration(1n);
  const first = Buffer.from(makeBody(1n, smallTail()));
  await write(writer, 1n, first);

  const plain = client(1n, { smallUploads: false });
  const second = Buffer.from(makeBody(2n, smallTail()));
  await write(plain, 2n, second);

  const stored = s3.objects.get(generationKey(2n, 1n))!;
  assert.deepEqual(stored.body, second);
  assert.equal(stored.metadata['ltx-generation'], '1');
  assert.equal(stored.metadata['ltx-timestamp'], '1700000000000');
  assert.deepEqual(await read(plain, 1n), first);
  assert.deepEqual(await read(plain, 1n, 130, 10), first.subarray(130, 140));
});

test('smallUploads.limit is the size up to which a file is stored compressed, and no reader needs to know it', async () => {
  const { s3, client } = setup();
  // 600 bytes which do not compress, in a file of 1,500
  const tail = new Uint8Array(1400);
  tail.set(randomBytes(600), 100);
  const body = Buffer.from(makeBody(1n, tail));

  const writer = client(null);
  await writer.registerGeneration(1n);
  await write(writer, 1n, body);
  assert.deepEqual(s3.objects.get(generationKey(1n, 1n))!.body, body);

  const larger = client(1n, { smallUploads: { limit: 1024 } });
  await write(larger, 2n, Buffer.from(makeBody(2n, tail)));
  const stored = s3.objects.get(generationKey(2n, 1n))!;
  assert.ok(isCompressed(stored.body));
  assert.ok(stored.body.length > SMALL_OBJECT_LIMIT && stored.body.length <= 1024, `${stored.body.length} bytes`);

  // A client with the default limit reads it, whole and by ranges, listed or not
  const second = inflateSync(stored.body);
  const reader = client(null);
  assert.deepEqual(await read(reader, 2n, 1200, 30), second.subarray(1200, 1230));
  assert.deepEqual(await read(reader, 2n), second);
  assert.deepEqual(await read(client(null), 2n), second);
});

test('a file above smallUploads.maxFileSize is not compressed, nor one which is a small object as it is', async () => {
  const { s3, client } = setup();
  const writer = client(null);
  await writer.registerGeneration(1n);

  // Zeros compress to a few bytes: only the size of the file keeps it from being compressed
  const large = Buffer.from(makeBody(1n, new Uint8Array(SMALL_UPLOAD_MAX_FILE_SIZE)));
  await write(writer, 1n, large);
  assert.deepEqual(s3.objects.get(generationKey(1n, 1n))!.body, large);

  await write(client(1n, { smallUploads: { maxFileSize: 2 * SMALL_UPLOAD_MAX_FILE_SIZE } }), 2n, large);
  const stored = s3.objects.get(generationKey(2n, 1n))!;
  assert.ok(isCompressed(stored.body));
  assert.ok(stored.body.length <= SMALL_OBJECT_LIMIT, `${stored.body.length} bytes`);
  assert.deepEqual(await read(client(null), 2n), large);

  const small = Buffer.from(makeBody(3n, randomBytes(30)));
  assert.ok(small.length <= SMALL_OBJECT_LIMIT);
  await write(writer, 3n, small);
  assert.deepEqual(s3.objects.get(generationKey(3n, 1n))!.body, small);
});

test('the size of a file is the one of its object, when it is written, listed and found again', async () => {
  const { s3, client } = setup();
  const writer = client(null);
  await writer.registerGeneration(1n);
  const bodies = [Buffer.from(makeBody(1n, smallTail())), Buffer.from(makeBody(2n, randomBytes(400)))];
  const written = [await write(writer, 1n, bodies[0]), await write(writer, 2n, bodies[1])];
  const sizes = [s3.objects.get(generationKey(1n, 1n))!.body.length, bodies[1].length];
  assert.ok(sizes[0] < bodies[0].length);

  const reader = client(null);
  const listed: FileInfo[] = [];
  for await (const info of reader.ltxFiles({ level: 0, seek: 0n, useMetadata: false })) listed.push(info);
  const above = await reader.ltxFilesAbove!({ after: 0n, useMetadata: false });

  assert.deepEqual(written.map((info) => info.size), sizes);
  assert.deepEqual(listed.map((info) => info.size), sizes);
  assert.deepEqual(above.map((info) => info.size), sizes);

  // A file is read to its end with a size of 0, and its header by its own length: neither needs the listed size
  for (let i = 0; i < bodies.length; i++) {
    assert.deepEqual(await read(reader, listed[i].minTXID), bodies[i]);
    assert.equal((await fetchLtxHeader(reader, listed[i])).minTXID, listed[i].minTXID);
  }
});

/**
 * A store which leaves Content-Length and Content-Range out, as an injected client or a store which is not S3 may.
 * It counts the bodies it answered with which are neither read to their end nor closed: each holds a connection.
 */
class Unsized extends MemoryS3 {
  private readonly bodies: Readable[] = [];
  /** The bodies which are neither read to their end nor destroyed. */
  get open(): number {
    return this.bodies.filter((body) => !body.readableEnded && !body.destroyed).length;
  }
  /** The most bodies which were open when another object was asked for. */
  openAtSend = 0;
  /** Fails the requests for an object it returns true for. */
  fail: ((command: GetObjectCommand) => boolean) | null = null;
  /** The size of the chunks a body comes in: all of it at once by default. */
  chunkSize = Infinity;
  /** The bytes of the bodies which were read from the store. */
  pulled = 0;
  /** A body which stops after its first chunk, and never ends: the next object asked for is answered with it. */
  stalled: PassThrough | null = null;
  /** Whether the whole object is the answer to a range, as from a store which does not know ranges. */
  ignoreRanges = false;

  async send(command: unknown): Promise<any> {
    if (command instanceof GetObjectCommand) {
      this.openAtSend = Math.max(this.openAtSend, this.open);
      if (this.fail?.(command)) throw new Error('the request failed');
      if (this.ignoreRanges) command.input.Range = undefined;
    }
    const res = await super.send(command);
    if (command instanceof GetObjectCommand) {
      delete res.ContentLength;
      delete res.ContentRange;
      const body = await buffer(res.Body);
      if (this.stalled !== null) {
        res.Body = this.stalled;
        this.stalled.write(body.subarray(0, Math.min(body.length, this.chunkSize)));
        this.stalled = null;
      } else {
        const store = this;
        res.Body = Readable.from(
          (function* () {
            for (let at = 0; at < body.length; at += store.chunkSize) {
              const chunk = body.subarray(at, Math.min(body.length, at + store.chunkSize));
              store.pulled += chunk.length;
              yield chunk;
            }
          })(),
        );
      }
      this.bodies.push(res.Body);
    }
    return res;
  }
}

test('a store which does not tell the size of an object has its files read all the same', async () => {
  const s3 = new Unsized();
  const client = (generation: bigint | null): S3ReplicaClient =>
    new S3ReplicaClient({ bucket: 'b', prefix: 'db', client: s3, generation });
  const writer = client(null);
  await writer.registerGeneration(1n);
  const bodies = [
    Buffer.from(makeBody(1n, smallTail())),
    Buffer.from(makeBody(2n, randomBytes(400))),
    Buffer.from(makeBody(3n, randomBytes(3 * MAX_SMALL_OBJECT_LIMIT))),
  ];
  for (let i = 0; i < bodies.length; i++) await write(writer, BigInt(i + 1), bodies[i]);
  assert.ok(isCompressed(s3.objects.get(generationKey(1n, 1n))!.body));

  for (const reader of [writer, client(null)]) {
    for (let i = 0; i < bodies.length; i++) {
      const txid = BigInt(i + 1);
      const file = { level: 0, minTXID: txid, maxTXID: txid };
      assert.deepEqual(Buffer.from(await reader.readLtxFile({ ...file, offset: 0, size: 0 })), bodies[i]);
      assert.deepEqual(await read(reader, txid), bodies[i]);
      assert.deepEqual(await read(reader, txid, 110, 40), bodies[i].subarray(110, 150));
      assert.deepEqual(await read(reader, txid, 150), bodies[i].subarray(150));
      assert.deepEqual(await read(reader, txid, bodies[i].length + 1, 10), Buffer.alloc(0));
    }
  }

  // A reader which stops before the end of a plain file closes its body
  const stream = await client(null).openLtxFile({ level: 0, minTXID: 3n, maxTXID: 3n, offset: 0, size: 0 });
  const chunks = stream[Symbol.asyncIterator]();
  assert.equal(Buffer.from((await chunks.next()).value).subarray(0, 4).toString(), 'LTX1');
  await chunks.return!();
  assert.ok(stream.destroyed);
  assert.equal(s3.open, 0);

  // No body was open while another object was asked for: with a pool of connections, each would wait for the other
  assert.equal(s3.openAtSend, 0);
});

test('a read leaves no body open when it fails, or when its stream is destroyed before it is read', async () => {
  const s3 = new Unsized();
  const client = (generation: bigint | null): S3ReplicaClient =>
    new S3ReplicaClient({ bucket: 'b', prefix: 'db', client: s3, generation });
  const writer = client(null);
  await writer.registerGeneration(1n);
  const body = Buffer.from(makeBody(1n, randomBytes(3 * MAX_SMALL_OBJECT_LIMIT)));
  await write(writer, 1n, body);
  const file = { level: 0, minTXID: 1n, maxTXID: 1n };

  // The range is answered, then the request which looks for a small object fails
  s3.fail = (command) => command.input.Range === `bytes=0-${MAX_SMALL_OBJECT_LIMIT}`;
  await assert.rejects(writer.openLtxFile({ ...file, offset: 110, size: 40 }), /the request failed/);
  assert.equal(s3.open, 0);
  s3.fail = null;

  // A plain file is passed on as a stream, which its reader may never read: compaction closes the files it opened
  // when it cannot open the next one
  const stream = await writer.openLtxFile({ ...file, offset: 0, size: 0 });
  assert.equal(s3.open, 1);
  stream.destroy();
  await once(stream, 'close');
  assert.equal(s3.open, 0);
});

test('a range whose size the store did not tell is not held in memory when it is a large one', async () => {
  const s3 = new Unsized();
  const writer = new S3ReplicaClient({ bucket: 'b', prefix: 'db', client: s3, generation: null });
  await writer.registerGeneration(1n);
  const body = Buffer.from(makeBody(1n, randomBytes(256 * 1024)));
  await write(writer, 1n, body);
  s3.chunkSize = 1024;

  s3.pulled = 0;
  const stream = await writer.openLtxFile({ level: 0, minTXID: 1n, maxTXID: 1n, offset: 150, size: 0 });
  // Enough was read to tell that the object is not a small one, which a compressed file is: the rest is not read
  // before its reader asks for it
  assert.ok(s3.pulled <= 2 * MAX_SMALL_OBJECT_LIMIT, `${s3.pulled} bytes read`);
  assert.equal(s3.open, 1);
  assert.deepEqual(await buffer(stream), body.subarray(150));
  assert.equal(s3.open, 0);
  // The range was enough: no other request was sent
  assert.equal(s3.openAtSend, 0);
});

test('a large object is not read whole to tell that it is not a small one', async () => {
  const s3 = new Unsized();
  const writer = new S3ReplicaClient({ bucket: 'b', prefix: 'db', client: s3, generation: null });
  await writer.registerGeneration(1n);
  await write(writer, 1n, Buffer.from(makeBody(1n, smallTail())));
  // The writer remembers a small object, which is a large one by now, in a store which answers a range with all of it
  const large = Buffer.from(makeBody(1n, randomBytes(256 * 1024)));
  s3.objects.get(generationKey(1n, 1n))!.body = large;
  s3.ignoreRanges = true;
  s3.chunkSize = 1024;

  const stream = await writer.openLtxFile({ level: 0, minTXID: 1n, maxTXID: 1n, offset: 150, size: 0 });
  assert.ok(s3.pulled <= 4 * MAX_SMALL_OBJECT_LIMIT, `${s3.pulled} bytes read`);
  assert.equal(s3.open, 1);
  stream.destroy();
  assert.equal(s3.open, 0);
});

test('a stream which is destroyed while it waits for the store closes its body at once', async () => {
  const s3 = new Unsized();
  const writer = new S3ReplicaClient({ bucket: 'b', prefix: 'db', client: s3, generation: null });
  await writer.registerGeneration(1n);
  await write(writer, 1n, Buffer.from(makeBody(1n, randomBytes(3 * MAX_SMALL_OBJECT_LIMIT))));
  // The first chunk tells that the object is not a small one: the file is passed on as a stream
  s3.chunkSize = 2 * MAX_SMALL_OBJECT_LIMIT;

  for (const [offset, size] of [[0, 0], [150, 0]]) {
    const stalled = new PassThrough();
    s3.stalled = stalled;
    const stream = await writer.openLtxFile({ level: 0, minTXID: 1n, maxTXID: 1n, offset, size });
    const chunks = stream[Symbol.asyncIterator]();
    assert.equal((await chunks.next()).done, false);
    // The next chunk never comes
    const waiting = chunks.next();
    await new Promise((resolve) => setImmediate(resolve));
    assert.equal(stalled.destroyed, false);

    stream.destroy();
    assert.equal(stalled.destroyed, true, `offset ${offset}`);
    await waiting.catch(() => {});
  }
});

test('smallUploads.maxFileSize must be a positive integer', () => {
  for (const maxFileSize of [0, -1, 1.5, Number.NaN]) {
    const options = { bucket: 'b', client: new MemoryS3(), smallUploads: { maxFileSize } };
    assert.throws(() => new S3ReplicaClient(options), RangeError);
  }
});

test('smallUploads.limit must be an integer from 1 to the largest limit', () => {
  for (const limit of [0, -1, 1.5, Number.NaN, MAX_SMALL_OBJECT_LIMIT + 1]) {
    const options = { bucket: 'b', client: new MemoryS3(), smallUploads: { limit } };
    assert.throws(() => new S3ReplicaClient(options), RangeError);
  }
});

test('a range of a large level-0 file is read without the rest of the file', async () => {
  const { client, sent } = setup();
  const writer = client(null);
  await writer.registerGeneration(1n);
  const body = Buffer.from(makeBody(1n, randomBytes(3 * MAX_SMALL_OBJECT_LIMIT)));
  await write(writer, 1n, body);

  for (const reader of [writer, client(null)]) {
    assert.deepEqual(await read(reader, 1n, 5000, 100), body.subarray(5000, 5100));
    assert.deepEqual(await read(reader, 1n, body.length + 1, 10), Buffer.alloc(0));
  }
  sent();
  assert.deepEqual(await read(writer, 1n, 5000, 100), body.subarray(5000, 5100));
  const commands = sent();
  assert.equal(commands.length, 1);
  assert.ok(commands[0] instanceof GetObjectCommand);
  assert.equal(commands[0].input.Range, 'bytes=5000-5099');
});

test('a file written again in the other form is read by a client which remembers the first one', async () => {
  const { s3, client, sent } = setup();
  const writer = client(null);
  await writer.registerGeneration(1n);
  const large = Buffer.from(makeBody(1n, randomBytes(3 * MAX_SMALL_OBJECT_LIMIT)));
  await write(writer, 1n, large);
  const reader = client(null);
  assert.deepEqual(await read(reader, 1n, 100, 20), large.subarray(100, 120));

  // The same generation writes the transaction again, and the file is now a small one
  const small = Buffer.from(makeBody(1n, smallTail()));
  await write(client(1n), 1n, small);
  assert.ok(isCompressed(s3.objects.get(generationKey(1n, 1n))!.body));

  // The reader takes the object for a large one: the answer to its range tells it otherwise
  sent();
  assert.deepEqual(await read(reader, 1n, 100, 20), small.subarray(100, 120));
  assert.deepEqual(await read(reader, 1n, 185, 20), small.subarray(185));
  const commands = sent();
  assert.equal(commands.filter((command) => command instanceof ListObjectsV2Command).length, 0);
  assert.equal(commands.length, 4);
});

test('a database whose small writes were uploaded compressed is restored', async (t) => {
  const { s3, client } = setup();
  const source = createWALDB(['a', 'b', 'c']);
  const writer = client(null);
  await writer.registerGeneration(1n);
  const replica = new Replica(source.path, writer);
  t.after(() => replica.close());
  t.after(() => source.close());

  await replica.sync();
  const insert = source.db.prepare('INSERT INTO t (name) VALUES (?)');
  for (const name of ['d', 'e', 'f']) {
    insert.run(name);
    await replica.sync();
  }

  // The first file has the whole database, the others one page each
  for (const txid of [2n, 3n, 4n]) {
    const stored = s3.objects.get(generationKey(txid, 1n))!;
    assert.ok(isCompressed(stored.body));
    assert.ok(stored.body.length <= SMALL_OBJECT_LIMIT, `${stored.body.length} bytes`);
  }

  const reader = client(null);
  reader.openLtxFile = async () => assert.fail('buffered reads should bypass openLtxFile');
  const [info] = await Array.fromAsync(reader.ltxFiles({ level: 0, seek: 2n, useMetadata: false }));
  const header = await fetchLtxHeader(reader, info);
  const index = await fetchPageIndex(reader, info);
  assert.equal(index.size, 1);
  for (const [pgno, entry] of index) {
    const page = await fetchPage(reader, entry.level, entry.minTXID, entry.maxTXID, entry.offset, entry.size);
    assert.equal(page.header.pgno, pgno);
    assert.equal(page.data.length, header.pageSize);
  }

  const outDir = mkdtempSync(join(tmpdir(), 'sqlite-js-stream-small-'));
  t.after(() => rmSync(outDir, { recursive: true, force: true }));
  const outPath = join(outDir, 'restored.db');
  const restorer = new Replica(outPath, client(null));
  t.after(() => restorer.close());
  await restorer.restore({ outputPath: outPath });

  const restored = new DatabaseSync(outPath);
  const names = (restored.prepare('SELECT name FROM t ORDER BY id').all() as Array<{ name: string }>).map((row) => row.name);
  const integrity = (restored.prepare('PRAGMA integrity_check').get() as { integrity_check: string }).integrity_check;
  restored.close();
  assert.deepEqual(names, ['a', 'b', 'c', 'd', 'e', 'f']);
  assert.equal(integrity, 'ok');
});
