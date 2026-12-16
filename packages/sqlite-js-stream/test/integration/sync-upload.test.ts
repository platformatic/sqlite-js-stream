import { test, type TestContext } from 'node:test';
import assert from 'node:assert/strict';
import { DatabaseSync } from 'node:sqlite';
import { ReadStream } from 'node:fs';
import { open, readFile } from 'node:fs/promises';
import type { Readable } from 'node:stream';
import { join } from 'node:path';

import {
  Replica,
  FileReplicaClient,
  formatFilename,
  type ReplicaClient,
  type FileInfo,
  type LTXFilesOptions,
  type OpenLTXFileOptions,
  type WriteLTXFileOptions,
} from '../../src/index.ts';
import type { Logger } from '../../src/util/logger.ts';
import { createWALDB, makeTempDir } from '../helpers/make-db.ts';

interface Upload {
  txID: bigint;
  fromFile: boolean;
  bytes: Buffer;
}

/** A ReplicaClient which records what it is given to upload. */
class RecordingClient implements ReplicaClient {
  private inner: FileReplicaClient;
  uploads: Upload[] = [];
  constructor(inner: FileReplicaClient) {
    this.inner = inner;
  }
  type(): string {
    return this.inner.type();
  }
  init(): Promise<void> {
    return this.inner.init();
  }
  ltxFiles(opts: LTXFilesOptions): AsyncIterable<FileInfo> {
    return this.inner.ltxFiles(opts);
  }
  openLtxFile(opts: OpenLTXFileOptions): Promise<Readable> {
    return this.inner.openLtxFile(opts);
  }
  async writeLtxFile(opts: WriteLTXFileOptions, body: AsyncIterable<Uint8Array | string>): Promise<FileInfo> {
    const chunks: Buffer[] = [];
    for await (const chunk of body) chunks.push(Buffer.from(chunk));
    const bytes = Buffer.concat(chunks);
    this.uploads.push({ txID: opts.maxTXID, fromFile: body instanceof ReadStream, bytes });
    return this.inner.writeLtxFile(opts, [bytes] as unknown as AsyncIterable<Uint8Array>);
  }
  deleteLtxFiles(infos: FileInfo[]): Promise<void> {
    return this.inner.deleteLtxFiles(infos);
  }
  deleteAll(): Promise<void> {
    return this.inner.deleteAll();
  }
  setLogger(logger: Logger): void {
    this.inner.setLogger(logger);
  }
}

function localFile(dbPath: string, txID: bigint): Promise<Buffer> {
  return readFile(join(`${dbPath}-litestream`, 'ltx', '0', formatFilename(txID, txID)));
}

function names(path: string): string[] {
  const db = new DatabaseSync(path);
  const out: string[] = [];
  for (const row of db.prepare('SELECT name FROM t ORDER BY id').all() as Array<{ name: string }>) out.push(row.name);
  db.close();
  return out;
}

/** Counts the fsyncs of files from now on. */
async function countFsyncs(t: TestContext): Promise<() => number> {
  const fh = await open(makeTempDir('fsync-'), 'r');
  const proto = Object.getPrototypeOf(fh);
  await fh.close();
  const mock = t.mock.method(proto, 'sync');
  return () => mock.mock.callCount();
}

test('a sync uploads the small file it wrote from memory, with the bytes of the local file', async (t) => {
  const tdb = createWALDB(['a']);
  const client = new RecordingClient(new FileReplicaClient(makeTempDir('repl-')));
  const replica = new Replica(tdb.path, client);
  t.after(() => {
    replica.close();
    tdb.close();
  });

  await replica.sync();
  tdb.db.prepare('INSERT INTO t (name) VALUES (?)').run('b');
  await replica.sync();

  assert.equal(client.uploads.length, 2);
  for (const upload of client.uploads) {
    assert.equal(upload.fromFile, false);
    assert.deepEqual(upload.bytes, await localFile(tdb.path, upload.txID));
  }

  const out = join(makeTempDir('restore-'), 'out.db');
  await new Replica(out, client).restore({ outputPath: out });
  assert.deepEqual(names(out), ['a', 'b']);
});

test('a sync uploads a file larger than its write buffer from the local file', async (t) => {
  const tdb = createWALDB([]);
  const insert = tdb.db.prepare('INSERT INTO t (name) VALUES (?)');
  // More pages than the 256 KiB buffer of a sync holds, and bytes which do not compress to less.
  for (let i = 0; i < 120; i++) {
    let name = '';
    for (let j = 0; j < 4000; j++) name += String.fromCharCode(33 + Math.floor(Math.random() * 90));
    insert.run(name);
  }
  const client = new RecordingClient(new FileReplicaClient(makeTempDir('repl-')));
  const replica = new Replica(tdb.path, client);
  t.after(() => {
    replica.close();
    tdb.close();
  });

  await replica.sync();

  assert.equal(client.uploads.length, 1);
  assert.ok(client.uploads[0].bytes.length > 256 * 1024, `the file has ${client.uploads[0].bytes.length} bytes`);
  assert.equal(client.uploads[0].fromFile, true);
  assert.deepEqual(client.uploads[0].bytes, await localFile(tdb.path, 1n));
});

test('a file which a sync wrote and could not upload is uploaded from the local file by the next one', async (t) => {
  const tdb = createWALDB(['a']);
  const client = new RecordingClient(new FileReplicaClient(makeTempDir('repl-')));
  const replica = new Replica(tdb.path, client);
  t.after(() => {
    replica.close();
    tdb.close();
  });

  const failing = t.mock.method(client, 'writeLtxFile', async () => {
    throw new Error('store unavailable');
  });
  await assert.rejects(replica.sync(), /store unavailable/);
  failing.mock.restore();

  tdb.db.prepare('INSERT INTO t (name) VALUES (?)').run('b');
  await replica.sync();

  assert.equal(client.uploads.length, 2);
  assert.deepEqual([client.uploads[0].txID, client.uploads[0].fromFile], [1n, true]);
  assert.deepEqual([client.uploads[1].txID, client.uploads[1].fromFile], [2n, false]);
  assert.deepEqual(client.uploads[0].bytes, await localFile(tdb.path, 1n));
  assert.deepEqual(client.uploads[1].bytes, await localFile(tdb.path, 2n));
});

test('a sync fsyncs the file it writes, unless the replica is told not to', async (t) => {
  const fsyncs = await countFsyncs(t);

  const durable = createWALDB(['a']);
  const first = new Replica(durable.path, new FileReplicaClient(makeTempDir('repl-')));
  // The file client fsyncs what it stores: only the local file of the sync is counted.
  const upload = t.mock.method(first.client, 'writeLtxFile', async (opts: WriteLTXFileOptions) => ({
    ...opts,
    size: 0,
    createdAt: 0,
  }));
  await first.sync();
  assert.equal(fsyncs(), 1);
  first.close();
  durable.close();
  upload.mock.restore();

  const tdb = createWALDB(['a']);
  const client = new RecordingClient(new FileReplicaClient(makeTempDir('repl-')));
  const replica = new Replica(tdb.path, client, undefined, { fsync: false });
  t.after(() => {
    replica.close();
    tdb.close();
  });
  t.mock.method(client, 'writeLtxFile', async (opts: WriteLTXFileOptions, body: AsyncIterable<Uint8Array>) => {
    const chunks: Buffer[] = [];
    for await (const chunk of body) chunks.push(Buffer.from(chunk));
    client.uploads.push({ txID: opts.maxTXID, fromFile: false, bytes: Buffer.concat(chunks) });
    return { ...opts, size: 0, createdAt: 0 };
  });
  await replica.sync();
  tdb.db.prepare('INSERT INTO t (name) VALUES (?)').run('b');
  await replica.sync();

  assert.equal(fsyncs(), 1);
  assert.equal(client.uploads.length, 2);
  assert.deepEqual(client.uploads[1].bytes, await localFile(tdb.path, 2n));
});
