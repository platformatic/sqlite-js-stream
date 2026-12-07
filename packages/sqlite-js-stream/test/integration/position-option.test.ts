import { test } from 'node:test';
import assert from 'node:assert/strict';
import { DatabaseSync } from 'node:sqlite';
import type { Readable } from 'node:stream';
import { join } from 'node:path';

import {
  Replica,
  FileReplicaClient,
  type ReplicaClient,
  type FileInfo,
  type LTXFilesOptions,
  type OpenLTXFileOptions,
  type WriteLTXFileOptions,
} from '../../src/index.ts';
import type { Logger } from '../../src/util/logger.ts';
import { createWALDB, makeTempDir } from '../helpers/make-db.ts';

/** A ReplicaClient which counts the listings of its levels. */
class CountingClient implements ReplicaClient {
  private inner: FileReplicaClient;
  listings = 0;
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
    this.listings++;
    return this.inner.ltxFiles(opts);
  }
  openLtxFile(opts: OpenLTXFileOptions): Promise<Readable> {
    return this.inner.openLtxFile(opts);
  }
  writeLtxFile(opts: WriteLTXFileOptions, body: AsyncIterable<Uint8Array | string>): Promise<FileInfo> {
    return this.inner.writeLtxFile(opts, body);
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

function rows(path: string): number {
  const db = new DatabaseSync(path);
  const { n } = db.prepare('SELECT count(*) AS n FROM t').get() as { n: number };
  db.close();
  return n;
}

test('a replica given its position does not scan the levels for its first sync', async (t) => {
  const tdb = createWALDB(['a', 'b']);
  const client = new CountingClient(new FileReplicaClient(makeTempDir('repl-')));
  const replica = new Replica(tdb.path, client, undefined, { position: 0n });
  t.after(() => {
    replica.close();
    tdb.close();
  });

  assert.equal(await replica.pos(), 0n);
  await replica.sync();
  assert.equal(client.listings, 0);
  assert.ok((await replica.pos()) > 0n);

  const out = join(makeTempDir('out-'), 'db.db');
  await replica.restore({ outputPath: out });
  assert.equal(rows(out), 2);
});

test('without it, the first sync reads the position from the replica', async (t) => {
  const tdb = createWALDB(['a']);
  const client = new CountingClient(new FileReplicaClient(makeTempDir('repl-')));
  const replica = new Replica(tdb.path, client);
  t.after(() => {
    replica.close();
    tdb.close();
  });

  await replica.sync();
  assert.ok(client.listings > 0);
});

test('a new writer of a replica with files goes on from the position it is given', async (t) => {
  const tdb = createWALDB(['a', 'b']);
  const inner = new FileReplicaClient(makeTempDir('repl-'));
  const first = new Replica(tdb.path, inner);
  await first.sync();
  const position = await first.calcPos();
  first.close();
  assert.ok(position > 0n);

  const client = new CountingClient(inner);
  const second = new Replica(tdb.path, client, undefined, { position });
  t.after(() => {
    second.close();
    tdb.close();
  });

  tdb.db.prepare('INSERT INTO t (name) VALUES (?)').run('c');
  await second.sync();
  assert.equal(client.listings, 0);
  assert.equal(await second.pos(), await second.calcPos());

  const out = join(makeTempDir('out-'), 'db.db');
  await second.restore({ outputPath: out });
  assert.equal(rows(out), 3);
});

test('a position is a non-negative bigint', () => {
  const client = new FileReplicaClient(makeTempDir('repl-'));

  assert.throws(() => new Replica('/tmp/none.db', client, undefined, { position: -1n }), TypeError);
  // @ts-expect-error a number is not a TXID
  assert.throws(() => new Replica('/tmp/none.db', client, undefined, { position: 1 }), TypeError);
});
