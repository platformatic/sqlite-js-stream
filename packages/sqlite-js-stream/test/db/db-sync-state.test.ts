import { test } from 'node:test';
import { DatabaseSync } from 'node:sqlite';
import assert from 'node:assert/strict';
import { chmod, copyFile, mkdir, readdir, readFile, rm, symlink } from 'node:fs/promises';
import { join } from 'node:path';
import { setTimeout as sleep } from 'node:timers/promises';

import { Decoder } from '../../src/index.ts';
import { LocalDatabase } from '../../src/db.ts';
import { PartialWAL, WALReader } from '../../src/wal/index.ts';
import { createWALDB } from '../helpers/make-db.ts';

/** The header of a local level-0 file, and the number of its pages. */
async function describe(db: LocalDatabase, txID: bigint) {
  const dec = new Decoder(new Uint8Array(await readFile(db.ltxPath(0, txID, txID))));
  dec.decodeHeader();
  const header = dec.Header();
  const data = new Uint8Array(header.pageSize);
  let pages = 0;
  while (dec.decodePage(data) !== null) pages++;
  dec.close();
  return { header, pages };
}

test('each sync resumes where the one before it ended, whether or not its state was kept', async (t) => {
  const tdb = createWALDB(['a', 'b', 'c']);
  const db = await LocalDatabase.open(tdb.path);
  t.after(() => db.close());
  t.after(() => tdb.close());

  await db.sync();
  for (let i = 2n; i <= 12n; i++) {
    tdb.db.exec(`INSERT INTO t (name) VALUES ('row ${i}')`);
    // Every third sync reads its state from the local files, as a new instance does
    if (i % 3n === 0n) db.invalidate();
    const info = await db.sync();
    assert.equal(info?.minTXID, i);
    assert.equal(await db.pos(), i);
  }

  let end = 0n;
  for (let i = 1n; i <= 12n; i++) {
    const { header, pages } = await describe(db, i);
    if (i > 1n) {
      assert.equal(header.walOffset, end, `the file ${i} starts where the file ${i - 1n} ended in the WAL`);
      assert.ok(pages <= 2, `the file ${i} holds the pages of one insert, not a snapshot (${pages})`);
    }
    end = header.walOffset + header.walSize;
  }
});

test('an instance opened anew continues from the files of the one before it', async (t) => {
  const tdb = createWALDB(['a', 'b', 'c']);
  const first = await LocalDatabase.open(tdb.path);
  t.after(() => tdb.close());

  await first.sync();
  tdb.db.exec("INSERT INTO t (name) VALUES ('d')");
  await first.sync();
  const before = await describe(first, 2n);
  first.close();

  const second = await LocalDatabase.open(tdb.path);
  t.after(() => second.close());
  assert.equal(await second.pos(), 2n);

  tdb.db.exec("INSERT INTO t (name) VALUES ('e')");
  assert.equal((await second.sync())?.minTXID, 3n);
  const after = await describe(second, 3n);
  assert.equal(after.header.walOffset, before.header.walOffset + before.header.walSize);
  assert.ok(after.pages <= 2);
});

test('a directory or a link named as an LTX file is not the newest local file', async (t) => {
  const tdb = createWALDB(['a']);
  const db = await LocalDatabase.open(tdb.path);
  t.after(() => db.close());
  t.after(() => tdb.close());

  await db.sync();
  await mkdir(join(db.ltxLevelDir(0), '0000000000000063-0000000000000063.ltx'));
  await symlink(db.ltxPath(0, 1n, 1n), join(db.ltxLevelDir(0), '0000000000000064-0000000000000064.ltx'));
  db.invalidate();

  assert.equal(await db.pos(), 1n);
  tdb.db.exec("INSERT INTO t (name) VALUES ('b')");
  assert.equal((await db.sync())?.minTXID, 2n);
});

test('a snapshot between two syncs leaves the next one incremental', async (t) => {
  const tdb = createWALDB(['a', 'b']);
  const db = await LocalDatabase.open(tdb.path);
  t.after(() => db.close());
  t.after(() => tdb.close());

  await db.sync();
  tdb.db.exec("INSERT INTO t (name) VALUES ('c')");
  await db.sync();
  await db.snapshot();
  assert.equal(await db.pos(), 2n);

  tdb.db.exec("INSERT INTO t (name) VALUES ('d')");
  assert.equal((await db.sync())?.minTXID, 3n);
  const { header, pages } = await describe(db, 3n);
  const previous = await describe(db, 2n);
  assert.equal(header.walOffset, previous.header.walOffset + previous.header.walSize);
  assert.ok(pages <= 2);
});

test('a restore recorded on an instance replaces the position its syncs left', async (t) => {
  const tdb = createWALDB(['a']);
  const db = await LocalDatabase.open(tdb.path);
  t.after(() => db.close());
  t.after(() => tdb.close());

  await db.sync();
  tdb.db.exec("INSERT INTO t (name) VALUES ('b')");
  await db.sync();
  assert.equal(await db.pos(), 2n);

  await db.recordRestore(10n, null);
  assert.equal(await db.pos(), 10n);

  // Nothing tells where the restored database stands in the WAL: the next file is a snapshot
  tdb.db.exec("INSERT INTO t (name) VALUES ('c')");
  assert.equal((await db.sync())?.minTXID, 11n);
  assert.equal((await describe(db, 11n)).pages, tdb.pageCount());
});

test('when the WAL was reset behind its back, a sync reads it whole and writes a snapshot', async (t) => {
  const tdb = createWALDB(['a', 'b', 'c']);
  const db = await LocalDatabase.open(tdb.path);
  t.after(() => db.close());
  t.after(() => tdb.close());

  // Enough syncs for the next one to resume well inside the WAL
  await db.sync();
  for (let i = 0; i < 20; i++) {
    tdb.db.exec(`INSERT INTO t (name) VALUES ('row ${i}')`);
    await db.sync();
  }
  assert.equal(await db.pos(), 21n);

  // A checkpoint which is not the one of a sync: the WAL starts again, shorter than where the last sync ended
  tdb.db.exec('PRAGMA wal_checkpoint(TRUNCATE)');
  tdb.db.exec("INSERT INTO t (name) VALUES ('after the reset')");

  assert.equal((await db.sync())?.minTXID, 22n);
  assert.equal((await describe(db, 22n)).pages, tdb.pageCount());

  // And the syncs after it are incremental again, in the new WAL
  tdb.db.exec("INSERT INTO t (name) VALUES ('one more')");
  assert.equal((await db.sync())?.minTXID, 23n);
  const last = await describe(db, 23n);
  const snapshot = await describe(db, 22n);
  assert.ok(last.pages <= 2);
  assert.equal(last.header.walOffset, snapshot.header.walOffset + snapshot.header.walSize);
});

const cannotDenyReads = process.platform === 'win32' || process.getuid?.() === 0;

test('a WAL which cannot be read fails the sync and the snapshot, and no TXID is written', { skip: cannotDenyReads }, async (t) => {
  const tdb = createWALDB(['a']);
  const db = await LocalDatabase.open(tdb.path);
  t.after(() => db.close());
  t.after(() => tdb.close());

  // The reader of the instance has the WAL open already: only the reads of the instance itself fail
  assert.equal((await db.sync())?.minTXID, 1n);
  tdb.db.exec("INSERT INTO t (name) VALUES ('b')");

  await chmod(db.walPath(), 0o000);
  // A sync which resumes reads the end of the WAL, a snapshot reads it whole
  await assert.rejects(db.sync(), { code: 'EACCES' });
  await assert.rejects(db.snapshot(), { code: 'EACCES' });
  assert.equal(await db.pos(), 1n);
  assert.deepEqual(await readdir(db.ltxLevelDir(0)), ['0000000000000001-0000000000000001.ltx']);
  await assert.rejects(readdir(db.ltxLevelDir(9)), { code: 'ENOENT' });

  await chmod(db.walPath(), 0o644);
  assert.equal((await db.sync())?.minTXID, 2n);
  assert.ok((await describe(db, 2n)).pages <= 2);
});

test('a sync with nothing to write keeps the position, and the next write follows it', async (t) => {
  const tdb = createWALDB(['a']);
  const db = await LocalDatabase.open(tdb.path);
  t.after(() => db.close());
  t.after(() => tdb.close());

  await db.sync();
  assert.equal(await db.sync(), null);
  assert.equal(await db.sync(), null);
  assert.equal(await db.pos(), 1n);

  tdb.db.exec("INSERT INTO t (name) VALUES ('b')");
  assert.equal((await db.sync())?.minTXID, 2n);
  assert.ok((await describe(db, 2n)).pages <= 2);
});

test('two instances on the same database never write the same TXID', async (t) => {
  const tdb = createWALDB(['a']);
  const a = await LocalDatabase.open(tdb.path);
  const b = await LocalDatabase.open(tdb.path);
  t.after(() => a.close());
  t.after(() => b.close());
  t.after(() => tdb.close());

  assert.equal((await a.sync())?.minTXID, 1n);
  tdb.db.exec("INSERT INTO t (name) VALUES ('b')");
  assert.equal((await b.sync())?.minTXID, 2n);
  const second = await readFile(b.ltxPath(0, 2n, 2n));

  // The first instance still has TXID 1 as the newest: it must not write over the file of the second
  tdb.db.exec("INSERT INTO t (name) VALUES ('c')");
  assert.equal((await a.sync())?.minTXID, 3n);
  assert.deepEqual(await readFile(a.ltxPath(0, 2n, 2n)), second);
  assert.equal(await a.pos(), 3n);

  // And each file starts where the one before it ended in the WAL, whoever wrote it
  const two = await describe(a, 2n);
  const three = await describe(a, 3n);
  assert.equal(three.header.walOffset, two.header.walOffset + two.header.walSize);
  assert.ok(three.pages <= 2);

  tdb.db.exec("INSERT INTO t (name) VALUES ('d')");
  assert.equal((await b.sync())?.minTXID, 4n);
});

test('two instances which sync at the same time write two files, each with its own bytes', async (t) => {
  const tdb = createWALDB(['a']);
  const a = await LocalDatabase.open(tdb.path);
  const b = await LocalDatabase.open(tdb.path);
  t.after(() => a.close());
  t.after(() => b.close());
  t.after(() => tdb.close());

  await a.sync();

  for (let round = 0; round < 10; round++) {
    tdb.db.exec(`INSERT INTO t (name) VALUES ('round ${round}')`);
    // Both see the same newest file, and the same write to sync
    const results = await Promise.all([a.sync(), b.sync()]);
    const written = results.filter((info) => info !== null);
    assert.ok(written.length >= 1, 'the write was synced');
    assert.equal(new Set(written.map((info) => info!.minTXID)).size, written.length, 'no TXID was written twice');
  }

  // Every file is whole, follows the one before it in the WAL, and no temporary file is left
  const names = await readdir(a.ltxLevelDir(0));
  assert.deepEqual(names.filter((name) => name.endsWith('.tmp')), []);
  const pos = await a.pos();
  let end = 0n;
  for (let i = 1n; i <= pos; i++) {
    const { header } = await describe(a, i);
    if (i > 1n) assert.equal(header.walOffset, end, `the file ${i} starts where the file ${i - 1n} ended`);
    end = header.walOffset + header.walSize;
  }
});

test('an instance does not write a TXID again once the retention removed its file', async (t) => {
  const tdb = createWALDB(['a']);
  const a = await LocalDatabase.open(tdb.path);
  const b = await LocalDatabase.open(tdb.path);
  t.after(() => a.close());
  t.after(() => b.close());
  t.after(() => tdb.close());

  assert.equal((await a.sync())?.minTXID, 1n);
  tdb.db.exec("INSERT INTO t (name) VALUES ('b')");
  assert.equal((await b.sync())?.minTXID, 2n);
  tdb.db.exec("INSERT INTO t (name) VALUES ('c')");
  assert.equal((await b.sync())?.minTXID, 3n);

  // What the retention does to a local file of level 0 which was uploaded: its name is free again
  await rm(b.ltxPath(0, 2n, 2n));

  tdb.db.exec("INSERT INTO t (name) VALUES ('d')");
  assert.equal((await a.sync())?.minTXID, 4n);
  assert.deepEqual((await a.l0Files()).map((file) => file.minTXID), [1n, 3n, 4n]);
});

test('the syncs and the snapshots of an instance run one at a time', async (t) => {
  const tdb = createWALDB(['a']);
  // Each of them holds a read transaction while it reads the database: none may overlap
  let reading = 0;
  let overlapped = false;
  const openReader = (path: string) => {
    const conn = new DatabaseSync(path, { readOnly: true });
    return {
      exec(sql: string) {
        if (sql === 'BEGIN') overlapped ||= ++reading > 1;
        if (sql === 'COMMIT' || sql === 'ROLLBACK') reading--;
        conn.exec(sql);
      },
      prepare: (sql: string) => conn.prepare(sql),
      close: () => conn.close(),
    };
  };
  const db = await LocalDatabase.open(tdb.path, openReader);
  t.after(() => db.close());
  t.after(() => tdb.close());

  await db.sync();

  for (let round = 0; round < 10; round++) {
    tdb.db.exec(`INSERT INTO t (name) VALUES ('round ${round}')`);
    const results = await Promise.all([db.sync(), db.snapshot(), db.sync()]);
    const written = [results[0], results[2]].filter((info) => info !== null);
    assert.equal(written.length, 1, 'the write was synced once');
    assert.equal(written[0]!.minTXID, BigInt(round + 2));
  }

  assert.equal(overlapped, false, 'two of them ran at the same time');
});

test('a file added to the local ones by something else is seen by the next sync', async (t) => {
  const tdb = createWALDB(['a']);
  const db = await LocalDatabase.open(tdb.path);
  t.after(() => db.close());
  t.after(() => tdb.close());

  await db.sync();
  tdb.db.exec("INSERT INTO t (name) VALUES ('b')");
  await db.sync();
  assert.equal(await db.pos(), 2n);

  // What another thread or process which syncs the same database leaves: a newer file, which this instance did not
  // write and was not told of. A moment later, as a file system which dates its changes coarsely needs.
  await sleep(50);
  await copyFile(db.ltxPath(0, 2n, 2n), db.ltxPath(0, 7n, 7n));

  assert.equal(await db.pos(), 7n);
  tdb.db.exec("INSERT INTO t (name) VALUES ('c')");
  assert.equal((await db.sync())?.minTXID, 8n);
});

test('a sync which resumes holds the frames it reads, not a buffer of the size of the WAL', async (t) => {
  const tdb = createWALDB(['a']);
  const db = await LocalDatabase.open(tdb.path);
  t.after(() => db.close());
  t.after(() => tdb.close());

  // A WAL of some megabytes, which the first sync reads whole
  const insert = tdb.db.prepare('INSERT INTO t (name) VALUES (?)');
  for (let i = 0; i < 400; i++) insert.run('x'.repeat(8000));
  await db.sync();

  // Whatever array a resuming sync allocates stays far below the size of the WAL
  const wal = (await readFile(tdb.walPath)).length;
  assert.ok(wal > 3 * 1024 * 1024, `the WAL is ${wal} bytes`);
  const allocated: number[] = [];
  const Original = globalThis.Uint8Array;
  // Counts the arrays made with a length: those are the buffers which are allocated
  globalThis.Uint8Array = new Proxy(Original, {
    construct(target, args, newTarget) {
      if (typeof args[0] === 'number') allocated.push(args[0]);
      return Reflect.construct(target, args, newTarget);
    },
  });
  try {
    tdb.db.exec("INSERT INTO t (name) VALUES ('one more')");
    assert.equal((await db.sync())?.minTXID, 2n);
  } finally {
    globalThis.Uint8Array = Original;
  }

  const largest = Math.max(...allocated);
  // Its other buffers, e.g. the one it writes the file through, are of a fixed size
  assert.ok(largest < 1024 * 1024, `a resuming sync allocated ${largest} bytes at once, for a WAL of ${wal}`);
  assert.ok((await describe(db, 2n)).pages <= 2);
});

test('a partial WAL gives its header and its tail by their offsets, and nothing in between', () => {
  const header = Uint8Array.from({ length: 32 }, (_, i) => i);
  const tail = Uint8Array.from({ length: 10 }, (_, i) => 100 + i);
  const wal = new PartialWAL(1010, header, 1000, tail);

  assert.equal(wal.length, 1010);
  assert.deepEqual([...wal.subarray(0, 4)], [0, 1, 2, 3]);
  assert.deepEqual([...wal.subarray(1000, 1003)], [100, 101, 102]);
  assert.deepEqual([...wal.subarray(1008, 1010)], [108, 109]);
  assert.throws(() => wal.subarray(32, 64), /were not read/);
  assert.throws(() => wal.subarray(990, 1004), /were not read/);
  assert.throws(() => new WALReader(new PartialWAL(1010, new Uint8Array(32), 1000, tail)));
});

