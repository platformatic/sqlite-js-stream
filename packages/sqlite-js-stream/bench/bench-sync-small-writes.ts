/**
 * Small writes benchmark.
 *
 * An application which replicates every write syncs after each of them: a sync
 * then holds one small transaction, and its cost is what one write pays. This
 * measures that cost as the writes add up, i.e. as the local LTX files and the
 * WAL grow: it should stay flat. A cost which grows with the number of local
 * files or with the size of the WAL shows as a time which rises block after
 * block.
 *
 * Only the local step of a sync is measured, `LocalDatabase.sync()`: reading
 * the WAL and writing the LTX file. Nothing is uploaded.
 *
 * Tunables (env):
 *   SYNCS       syncs, one after each write                    (default 1000)
 *   BLOCK       syncs in each reported block                   (default 100)
 *   CHECKPOINT  checkpoint the WAL every this many syncs, as an
 *               application which bounds its WAL does; 0 never (default 0)
 *
 * Run:
 *   pnpm bench:small-writes
 *   SYNCS=5000 BLOCK=500 pnpm bench:small-writes
 *   CHECKPOINT=250 pnpm bench:small-writes
 */

import { readdir, rm, stat } from 'node:fs/promises';
import { dirname } from 'node:path';

import { LocalDatabase } from '../src/db.ts';
import { runCheckpoint } from '../src/index.ts';
import { createWALDB } from '../test/helpers/make-db.ts';

const SYNCS = Number(process.env.SYNCS ?? 1000);
const BLOCK = Number(process.env.BLOCK ?? 100);
const CHECKPOINT = Number(process.env.CHECKPOINT ?? 0);

async function sizeOf(path: string): Promise<number> {
  try {
    return (await stat(path)).size;
  } catch {
    return 0;
  }
}

async function main(): Promise<void> {
  const tdb = createWALDB(['value']);
  const db = await LocalDatabase.open(tdb.path);
  const update = tdb.db.prepare('UPDATE t SET name = ? WHERE id = 1');

  try {
    await db.sync();

    console.log('small writes: one sync after each write of one row');
    console.log(`syncs=${SYNCS} block=${BLOCK} checkpoint=${CHECKPOINT === 0 ? 'never' : `every ${CHECKPOINT} syncs`}`);
    console.log('');
    console.log('syncs            ms/sync   local files   WAL bytes');

    let first = 0;
    let last = 0;

    for (let done = 0; done < SYNCS; ) {
      const count = Math.min(BLOCK, SYNCS - done);
      const start = performance.now();

      for (let i = 0; i < count; i++) {
        done++;
        update.run(`value ${done}`);
        await db.sync();

        if (CHECKPOINT > 0 && done % CHECKPOINT === 0) {
          // As an application does between its transactions: the next sync resumes in the WAL which follows.
          runCheckpoint(tdb.db, await db.checkpointToken());
        }
      }

      const each = (performance.now() - start) / count;
      const files = (await readdir(db.ltxLevelDir(0))).length;
      const wal = await sizeOf(tdb.walPath);
      console.log(
        `${String(done - count + 1).padStart(6)}-${String(done).padEnd(8)} ${each.toFixed(2).padStart(8)} ${String(files).padStart(13)} ${String(wal).padStart(11)}`,
      );

      if (first === 0) first = each;
      last = each;
    }

    console.log('');
    console.log(`last block against the first: ${(last / first).toFixed(2)}x`);
  } finally {
    db.close();
    tdb.close();
    await rm(dirname(tdb.path), { recursive: true, force: true });
  }
}

await main();
