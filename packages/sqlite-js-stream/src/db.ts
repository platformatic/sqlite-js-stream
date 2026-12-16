/**
 * LocalDatabase is the internal engine that reads a SQLite database and its
 * `-wal` file and writes LTX files into a local cache (`<path>-litestream/ltx/`).
 *
 * It is deliberately NOT part of the public API: `Replica`/`Store` take a
 * database `path` and read directly, so the library is agnostic to whatever
 * SQLite driver the application uses. To keep snapshots consistent, it holds a
 * short-lived **read-only** `node:sqlite` read transaction that pins the WAL
 * (SQLite will not checkpoint/truncate the WAL past an active reader), while
 * reading the database + WAL files directly.
 */

import { DatabaseSync } from 'node:sqlite';
import { randomBytes, randomUUID } from 'node:crypto';
import { rmSync, writeFileSync } from 'node:fs';
import { link, open, readFile, readdir, rename, rm, stat, writeFile, type FileHandle } from 'node:fs/promises';
import { endianness } from 'node:os';
import nodePath from 'node:path';

import {
  Decoder,
  Encoder,
  HeaderFlagNoChecksum,
  HeaderSize,
  formatFilename,
  lockPgno,
  parseFilename,
  type FileInfo,
  type Header,
} from './ltx/index.ts';
import { FileSink } from './util/fs.ts';
import {
  PrevFrameMismatchError,
  WALFrameHeaderSize,
  WALHeaderSize,
  WALMagicBE,
  WALMagicLE,
  PartialWAL,
  WALReader,
  type WALBytes,
  WALEOFError,
  WALVersion,
  walChecksum,
  type ByteOrder,
} from './wal/index.ts';
import { SnapshotLevel } from './replica-client.ts';
import { mkdirAll } from './util/fs.ts';
import { DatabaseError, ErrIncompleteDatabase, LTXFormatError } from './errors.ts';

/**
 * ReaderConnection is the minimal SQLite connection used to pin a WAL read
 * snapshot during sync/snapshot. `node:sqlite`'s `DatabaseSync` satisfies it;
 * other drivers (e.g. libsql with an encryption key) can be plugged in via
 * {@link OpenReader}.
 */
export interface ReaderConnection {
  exec(sql: string): void;
  prepare(sql: string): { get(): unknown };
  close(): void;
}

/**
 * OpenReader opens a read-only {@link ReaderConnection} for a database path.
 * Defaults to a read-only `node:sqlite` connection.
 */
export type OpenReader = (path: string) => ReaderConnection;

/** Options of {@link LocalDatabase.open}. */
export interface LocalDatabaseOptions {
  /**
   * Whether the level-0 file of a sync is fsynced before it is published.
   * Defaults to true. Without it a sync does not wait for the disk, and the
   * file survives a crash of the process, not one of the machine: after a
   * power loss or a kernel crash a local file may be empty or cut short. To
   * turn off only where the local files are then thrown away with the
   * database, which is restored from the replica.
   */
  fsync?: boolean;
}

/**
 * PageLoader makes a page present in the database file, while a paged restore
 * fills it. It returns undefined when the page is already present.
 */
export type PageLoader = (pgno: number) => Promise<void> | undefined;

/**
 * CheckpointConnection is the minimal read-write SQLite connection used by
 * {@link runCheckpoint} to run `PRAGMA wal_checkpoint`. A
 * `node:sqlite` `DatabaseSync` satisfies it. It must not have an open
 * transaction.
 */
export interface CheckpointConnection {
  prepare(sql: string): { get(): unknown };
}

/**
 * CheckpointMode is a `wal_checkpoint` mode that resets the WAL. Both modes
 * guarantee that the next write starts a new WAL; `TRUNCATE` also truncates
 * the `-wal` file to zero bytes.
 */
export type CheckpointMode = 'RESTART' | 'TRUNCATE';

/**
 * CheckpointToken describes the position of the last sync, for
 * {@link runCheckpoint}. It is plain JSON, so it can be sent to the thread or
 * process that owns the writing connection.
 */
export interface CheckpointToken {
  /** Path of the database. */
  path: string;
  /** Local TXID of the last sync, as a decimal string. */
  txid: string;
  /** WAL salts recorded by the last sync. */
  salt1: number;
  salt2: number;
  /**
   * Number of WAL frames the last sync covered; 0 when it does not cover a
   * known WAL, in which case the checkpoint cannot keep the next sync
   * incremental.
   */
  frames: number;
}

/**
 * The record left by a checkpoint that reset the WAL right after a sync: the
 * next WAL (the one with `nextSalt1`) holds only changes on top of `txid`.
 */
interface CheckpointRecord {
  txid: bigint;
  salt1: number;
  salt2: number;
  nextSalt1: number;
}

/** Path of the checkpoint record of the database at `path`. */
function checkpointRecordPath(path: string): string {
  return nodePath.join(`${path}-litestream`, 'checkpoint');
}

/**
 * RestoredWAL describes the WAL written by {@link writeRestoredWAL}: the WAL
 * with these salts holds, after its first `walSize` bytes of frames, only
 * changes on top of the restored database, whose size is `commit` pages.
 */
export interface RestoredWAL {
  salt1: number;
  salt2: number;
  walSize: number;
  commit: number;
}

/** The record left by a restore which wrote the first WAL of the database. */
interface RestoreRecord extends RestoredWAL {
  txid: bigint;
}

/**
 * WriteRestoredWAL writes the first WAL of a database just restored at
 * `path`, unless the database is not in WAL mode: one commit frame, which
 * holds page 1 as it is in the database file, under random salts. Nothing
 * may have opened the database since the restore, and its `-shm` file must
 * not exist.
 *
 * SQLite recovers this WAL when the database is opened, and appends the next
 * commits to it under the same salts. Any reset of the WAL changes them: a
 * restart gives the next WAL a new salt-2, and a WAL deleted when the last
 * connection closes is created again with random salts. So while the WAL has
 * these salts, its frames after the first one are every change made since the
 * restore, even if a checkpoint copied some of them into the database file:
 * the next sync can be incremental, where it would otherwise have to upload a
 * snapshot of the whole database. Returns null when no WAL was written.
 */
export async function writeRestoredWAL(path: string, pageSize: number, commit: number): Promise<RestoredWAL | null> {
  const page = new Uint8Array(pageSize);
  const fh = await open(path, 'r');
  try {
    await readExact(fh, page, 0);
  } finally {
    await fh.close();
  }

  // The file format read and write versions are 2 in WAL mode
  if (page[18] !== 2 || page[19] !== 2) return null;

  const salts = randomBytes(8);
  const salt1 = salts.readUInt32BE(0);
  const salt2 = salts.readUInt32BE(4);
  // Like SQLite, compute the checksums in the native byte order
  const bo: ByteOrder = endianness() === 'LE' ? 'le' : 'be';
  const frameSize = WALFrameHeaderSize + pageSize;
  const wal = new Uint8Array(WALHeaderSize + frameSize);
  const view = new DataView(wal.buffer);

  view.setUint32(0, bo === 'le' ? WALMagicLE : WALMagicBE);
  view.setUint32(4, WALVersion);
  view.setUint32(8, pageSize);
  view.setUint32(12, 0); // checkpoint sequence
  view.setUint32(16, salt1);
  view.setUint32(20, salt2);
  let [s0, s1] = walChecksum(bo, 0, 0, wal.subarray(0, 24));
  view.setUint32(24, s0);
  view.setUint32(28, s1);

  const frame = WALHeaderSize;
  view.setUint32(frame, 1); // page number
  view.setUint32(frame + 4, commit); // database size after a commit
  view.setUint32(frame + 8, salt1);
  view.setUint32(frame + 12, salt2);
  wal.set(page, frame + WALFrameHeaderSize);
  [s0, s1] = walChecksum(bo, s0, s1, wal.subarray(frame, frame + 8));
  [s0, s1] = walChecksum(bo, s0, s1, page);
  view.setUint32(frame + 16, s0);
  view.setUint32(frame + 20, s1);

  const walPath = `${path}-wal`;
  const tmp = `${walPath}.tmp`;
  const out = await open(tmp, 'w');
  try {
    await out.writeFile(wal);
    await out.sync();
  } finally {
    await out.close();
  }
  await rename(tmp, walPath);

  return { salt1, salt2, walSize: frameSize, commit };
}

/**
 * RunCheckpoint checkpoints the WAL of `token.path` with `mode` through `conn`,
 * the connection that writes the database (with no open transaction), and,
 * if the WAL held exactly the frames of the sync described by `token`,
 * records that the next WAL continues from it. Returns whether it recorded it.
 *
 * It is synchronous, so no write on the calling thread can land between the
 * checkpoint and the record. No sync of the database may run between the
 * call that produced `token` and this one.
 *
 * The checkpoint runs as `RESTART` first: its `log` column (the number of
 * frames in the WAL) proves that no commit landed between the sync and the
 * checkpoint, and a complete `RESTART` guarantees that the next write starts
 * a new WAL. SQLite gives that WAL the old salt-1 plus one when the connection
 * that starts it has reset the WAL before (as `conn` just did); the next sync
 * accepts the new WAL only with that salt-1. Any other reset (another
 * checkpoint, or a WAL started by a different connection, which picks random
 * salts) falls back to a snapshot. `TRUNCATE` then truncates the `-wal` file.
 */
export function runCheckpoint(
  conn: CheckpointConnection,
  token: CheckpointToken,
  mode: CheckpointMode = 'TRUNCATE',
): boolean {
  if (mode !== 'RESTART' && mode !== 'TRUNCATE') {
    throw new DatabaseError(`unsupported checkpoint mode: ${mode}`);
  }
  const recordPath = checkpointRecordPath(token.path);
  rmSync(recordPath, { force: true });

  const r = conn.prepare('PRAGMA wal_checkpoint(RESTART)').get() as {
    busy: number;
    log: number;
    checkpointed: number;
  };
  const complete =
    token.frames > 0 && r.busy === 0 && r.log === token.frames && r.checkpointed === token.frames;

  if (complete) {
    const record = {
      txid: token.txid,
      salt1: token.salt1,
      salt2: token.salt2,
      nextSalt1: (token.salt1 + 1) >>> 0,
    };
    writeFileSync(recordPath, `${JSON.stringify(record)}\n`);
  }

  if (mode === 'TRUNCATE') {
    // Whatever the outcome, the next WAL is the one recorded above (or a
    // later one, which falls back to a snapshot).
    conn.prepare('PRAGMA wal_checkpoint(TRUNCATE)').get();
  }
  return complete;
}

function defaultOpenReader(path: string): ReaderConnection {
  return new DatabaseSync(path, { readOnly: true });
}

/** Reads the page size from the SQLite database header (bytes 16-17). */
function headerPageSize(buf: Uint8Array): number {
  const raw = buf.length >= 18 ? (buf[16] << 8) | buf[17] : 0;
  if (raw === 1) return 65536;
  return raw || 4096;
}

/**
 * LocalDatabase reads a database + WAL from disk, tracks the local replicated
 * position, and builds LTX files in the local cache.
 */
/** What the last sync of a database published, see {@link LocalDatabase}. */
interface SyncState {
  max: { level: number; minTXID: bigint; maxTXID: bigint };
  base: bigint;
  prev: { walOffset: number; walSize: number; salt1: number; salt2: number; commit: number };
  /** When the level-0 directory was last changed, as of the publication of `max`. */
  changed: bigint;
}

/** When a directory was last changed, i.e. had an entry added or removed; 0 when it is not there. */
async function levelZeroChange(dir: string): Promise<bigint> {
  try {
    return (await stat(dir, { bigint: true })).mtimeNs;
  } catch {
    return 0n;
  }
}

const noop = (): void => {};

export class LocalDatabase {
  readonly path: string;
  readonly metaPath: string;
  readonly pageSize: number;
  private conn: ReaderConnection | null = null;
  private openReader: OpenReader;
  private pageLoader: PageLoader | null = null;
  /**
   * What the last sync published: the newest local file, the TXID of the
   * last restore, and where that sync ended in the WAL, as its header says.
   * The next sync starts from it without reading it back from the disk. It is
   * the local position only: what the replica has is another matter, and a
   * file whose upload failed is still there to upload. Null until a sync
   * publishes a file, and after anything else changed the local files, see
   * {@link invalidate}.
   *
   * It belongs to this instance: the local files of a database are for one
   * instance to write. Another writer, be it a second instance, another
   * thread or another process, is found out by the change it leaves on the
   * level-0 directory, see {@link currentState}, or by the file it left under
   * the name this one is about to use, see {@link sync}.
   */
  private last: SyncState | null = null;

  /** Whether a level-0 file is fsynced before it is published, see {@link LocalDatabaseOptions.fsync}. */
  private readonly fsync: boolean;

  /** The bytes of the level-0 file the last sync published, when it is a small one, see {@link takeSynced}. */
  private synced: { txID: bigint; bytes: Uint8Array } | null = null;

  /** The last sync or snapshot of this instance which runs or waits, see {@link exclusive}. */
  private queue: Promise<void> = Promise.resolve();

  /**
   * Runs `fn` once the syncs and the snapshots asked to this instance before
   * it are done: a sync picks its TXID from the local files and publishes it
   * some awaits later, and a snapshot in between would read files which are
   * about to change.
   */
  private exclusive<T>(fn: () => Promise<T>): Promise<T> {
    const run = this.queue.then(fn);
    this.queue = run.then(noop, noop);
    return run;
  }

  /**
   * The state the last sync left, if the level-0 directory was not changed
   * since: a file published or removed there by anything else, another
   * instance, thread or process, changes its modification
   * time, and the local files are then read again. This tells such a writer
   * apart whenever the file system dates the two changes differently, which a
   * coarse clock does not for two changes a moment apart: the local files of
   * a database are for one instance to write.
   */
  private async currentState(): Promise<SyncState | null> {
    const state = this.last;
    if (state === null) return null;
    if ((await levelZeroChange(this.ltxLevelDir(0))) === state.changed) return state;
    this.last = null;
    return null;
  }

  private constructor(path: string, metaPath: string, pageSize: number, openReader: OpenReader, fsync: boolean) {
    this.path = path;
    this.metaPath = metaPath;
    this.pageSize = pageSize;
    this.openReader = openReader;
    this.fsync = fsync;
  }

  /**
   * Open opens a local database reader for `path`. It does not create the
   * database — the application owns it. `pageSize` is read from the database
   * header; a missing file falls back to the default page size. `openReader`
   * overrides the connection used to pin read snapshots.
   */
  static async open(
    path: string,
    openReader: OpenReader = defaultOpenReader,
    options: LocalDatabaseOptions = {},
  ): Promise<LocalDatabase> {
    const metaPath = `${path}-litestream`;
    await mkdirAll(nodePath.join(metaPath, 'ltx', '0'));

    let pageSize = 4096;
    try {
      const fh = await open(path, 'r');
      const buf = new Uint8Array(18);
      await fh.read(buf, 0, 18, 0);
      await fh.close();
      pageSize = headerPageSize(buf);
    } catch {
      /* database not present yet; use default page size */
    }

    return new LocalDatabase(path, metaPath, pageSize, openReader, options.fsync ?? true);
  }

  /** WalPath returns the path to the database's WAL file. */
  walPath(): string {
    return `${this.path}-wal`;
  }

  /**
   * BaseTXIDPath returns the path of the file recording the TXID a restore left
   * the database at, so that the next sync continues the replica's sequence.
   */
  baseTXIDPath(): string {
    return nodePath.join(this.metaPath, 'base-txid');
  }

  /** Returns the TXID recorded by a restore, or 0 if there is none. */
  private async baseTXID(): Promise<bigint> {
    try {
      return BigInt((await readFile(this.baseTXIDPath(), 'utf8')).trim());
    } catch {
      return 0n;
    }
  }

  /**
   * CheckpointPath returns the path of the file recording that a checkpoint
   * reset the WAL right after a sync (see {@link runCheckpoint}).
   */
  checkpointPath(): string {
    return checkpointRecordPath(this.path);
  }

  /** Returns the checkpoint record, or null if there is none. */
  private async checkpointRecord(): Promise<CheckpointRecord | null> {
    try {
      const r = JSON.parse(await readFile(this.checkpointPath(), 'utf8'));
      return { txid: BigInt(r.txid), salt1: r.salt1, salt2: r.salt2, nextSalt1: r.nextSalt1 };
    } catch {
      return null;
    }
  }

  /**
   * RestorePath returns the path of the file recording the WAL written by the
   * last restore (see {@link writeRestoredWAL}).
   */
  restorePath(): string {
    return nodePath.join(this.metaPath, 'restore');
  }

  /** Returns the restore record, or null if there is none. */
  private async restoreRecord(): Promise<RestoreRecord | null> {
    try {
      const r = JSON.parse(await readFile(this.restorePath(), 'utf8'));
      return { txid: BigInt(r.txid), salt1: r.salt1, salt2: r.salt2, walSize: r.walSize, commit: r.commit };
    } catch {
      return null;
    }
  }

  /**
   * RecordRestore records that a restore left the database at `txid`, so that
   * the next sync continues the replica's sequence after it. With the WAL
   * written by the restore, the next sync is incremental while that WAL is
   * the current one; otherwise it writes a snapshot. The caller discards the
   * local LTX files first.
   */
  async recordRestore(txid: bigint, wal: RestoredWAL | null): Promise<void> {
    this.invalidate();
    await rm(this.restorePath(), { force: true });
    await rm(this.checkpointPath(), { force: true });
    await writeFile(this.baseTXIDPath(), `${txid}\n`);
    if (wal !== null) {
      await writeFile(this.restorePath(), `${JSON.stringify({ txid: String(txid), ...wal })}\n`);
    }
  }

  /**
   * PagedPath returns the path of the file which exists while a paged restore
   * of the database has not filled every page.
   */
  pagedPath(): string {
    return nodePath.join(this.metaPath, 'paged');
  }

  /** Reports whether a paged restore of the database did not fill every page. */
  async incomplete(): Promise<boolean> {
    try {
      await stat(this.pagedPath());
      return true;
    } catch {
      return false;
    }
  }

  /**
   * SetPageLoader sets the function which makes a page present in the
   * database file before it is read from it, while a paged restore fills the
   * database, or removes it. Without it, an incomplete database is never read.
   */
  setPageLoader(loader: PageLoader | null): void {
    this.pageLoader = loader;
  }

  /** Throws if the database is incomplete and no page loader can fill it. */
  private async assertComplete(): Promise<void> {
    if (this.pageLoader === null && (await this.incomplete())) {
      throw new ErrIncompleteDatabase(this.path);
    }
  }

  /** Reads page `pgno` from the database file into `page`. */
  private async readDbPage(handle: FileHandle, page: Uint8Array, pgno: number): Promise<void> {
    const load = this.pageLoader?.(pgno);
    if (load !== undefined) await load;
    await readExact(handle, page, (pgno - 1) * page.length);
  }

  /** LTXDir returns the local LTX root directory. */
  ltxDir(): string {
    return nodePath.join(this.metaPath, 'ltx');
  }

  /** LTXLevelDir returns the local LTX directory for a level. */
  ltxLevelDir(level: number): string {
    return nodePath.join(this.ltxDir(), String(level));
  }

  /** LTXPath returns the local path of a single LTX file. */
  ltxPath(level: number, minTXID: bigint, maxTXID: bigint): string {
    return nodePath.join(this.ltxLevelDir(level), formatFilename(minTXID, maxTXID));
  }

  /** Lists local level-0 LTX files, sorted by TXID. */
  async l0Files(): Promise<FileInfo[]> {
    return this.filesForLevel(0);
  }

  /** Lists local LTX files for any level, sorted by TXID. */
  async filesForLevel(level: number): Promise<FileInfo[]> {
    const dir = this.ltxLevelDir(level);
    const out: FileInfo[] = [];
    let entries;
    try {
      entries = await readdir(dir, { withFileTypes: true });
    } catch (err) {
      if ((err as NodeJS.ErrnoException).code === 'ENOENT') return out;
      throw err;
    }
    for (const entry of entries) {
      if (!entry.isFile()) continue;
      let minTXID: bigint;
      let maxTXID: bigint;
      try {
        ({ minTXID, maxTXID } = parseFilename(entry.name));
      } catch {
        continue;
      }
      const st = await stat(nodePath.join(dir, entry.name));
      out.push({ level, minTXID, maxTXID, size: st.size, createdAt: st.mtimeMs });
    }
    out.sort((a, b) => (a.minTXID < b.minTXID ? -1 : a.minTXID > b.minTXID ? 1 : 0));
    return out;
  }

  /**
   * Pos returns the maximum TXID in the local cache, or the TXID recorded by a
   * restore if it is higher (0 if none).
   */
  async pos(): Promise<bigint> {
    const state = await this.currentState();
    if (state !== null) return state.max.maxTXID;
    const m = await this.maxFile();
    const base = await this.baseTXID();
    return m === null || m.maxTXID < base ? base : m.maxTXID;
  }

  /**
   * Forgets what the last sync published, so that the next sync reads the
   * local files again. To call after the local LTX files were changed by
   * anything but {@link sync}: a compaction, the retention, a restore.
   */
  invalidate(): void {
    this.last = null;
    this.synced = null;
  }

  /**
   * Returns the bytes of the level-0 file of `txID` if it is the one the last
   * sync published and it is a small one, and forgets them: an upload which
   * directly follows the sync does not read the file back. `null` otherwise,
   * and the file is then to be read.
   */
  takeSynced(txID: bigint): Uint8Array | null {
    const synced = this.synced;
    this.synced = null;
    return synced !== null && synced.txID === txID ? synced.bytes : null;
  }

  /**
   * Returns the TXID range of the local LTX file with the highest maxTXID
   * across all levels. Every sync asks for it, so it reads the names of the
   * files only: unlike {@link filesForLevel}, it does not stat each of them,
   * which would make a sync cost grow with the number of local files.
   */
  private async maxFile(): Promise<{ level: number; minTXID: bigint; maxTXID: bigint } | null> {
    let best: { level: number; minTXID: bigint; maxTXID: bigint } | null = null;
    for (let level = 0; level <= SnapshotLevel; level++) {
      let entries;
      try {
        entries = await readdir(this.ltxLevelDir(level), { withFileTypes: true });
      } catch (err) {
        if ((err as NodeJS.ErrnoException).code === 'ENOENT') continue;
        throw err;
      }
      for (const entry of entries) {
        // As filesForLevel(): a directory or a link named as an LTX file is not one.
        if (!entry.isFile()) continue;
        let range: { minTXID: bigint; maxTXID: bigint };
        try {
          range = parseFilename(entry.name);
        } catch (err) {
          // Not the name of an LTX file, e.g. a temporary file of a sync: it is not a local file to count.
          if (err instanceof LTXFormatError) continue;
          throw err;
        }
        if (best === null || range.maxTXID > best.maxTXID) best = { level, ...range };
      }
    }
    return best;
  }

  /**
   * Opens (and caches) a read-only connection used to hold a snapshot during
   * sync/snapshot. Not part of the public API; the DB file must exist.
   */
  private ensureConn(): ReaderConnection {
    if (this.conn === null) {
      this.conn = this.openReader(this.path);
      this.conn.exec('PRAGMA busy_timeout=5000');
    }
    return this.conn;
  }

  /**
   * Pins a WAL snapshot by starting a read transaction and issuing a read that
   * touches the database (a plain `SELECT 1` does not acquire the WAL read lock).
   * Rolls back if the read fails, so the next sync can start a new transaction.
   */
  private beginRead(): void {
    const conn = this.ensureConn();
    conn.exec('BEGIN');
    try {
      conn.prepare('SELECT count(*) FROM sqlite_master').get();
    } catch (err) {
      conn.exec('ROLLBACK');
      throw err;
    }
  }

  /** Releases the pinned read snapshot. */
  private commitRead(): void {
    if (this.conn !== null) {
      this.conn.exec('COMMIT');
    }
  }

  /** Current committed database size, in pages (as seen by the pinned reader). */
  private pageCount(): number {
    const r = this.ensureConn().prepare('PRAGMA page_count').get() as { page_count: number };
    return r.page_count;
  }

  /**
   * Sync builds a level-0 LTX file and writes it to the local cache.
   *
   * The file is never written over one which is there. Another instance on
   * the same database, i.e. another `Replica` of the same path, may have
   * published the next TXID since this one last read its position, which it
   * keeps in memory: the sync then reads the local files again and writes the
   * TXID which follows them.
   *
   * The syncs and the snapshots of an instance run one at a time, from the
   * choice of a TXID to its publication.
   */
  sync(): Promise<FileInfo | null> {
    return this.exclusive(async () => {
      const first = await this.syncOnce();
      if (first !== 'taken') return first;
      const second = await this.syncOnce();
      if (second !== 'taken') return second;
      throw new DatabaseError('sync: the local LTX files are written by another thread or process at the same time');
    });
  }

  /** One attempt of a sync: `taken` when the TXID it was to write is there already. */
  private async syncOnce(): Promise<FileInfo | null | 'taken'> {
    await this.assertComplete();
    // The newest local file and the TXID of the last restore give the position
    // of the sync and where it resumes from: they are what the last sync of
    // this instance left, or are read from the disk, once for the whole sync.
    const known: {
      max: { level: number; minTXID: bigint; maxTXID: bigint } | null;
      base: bigint;
      prev?: { walOffset: number; walSize: number; salt1: number; salt2: number; commit: number };
    } = (await this.currentState()) ?? { max: await this.maxFile(), base: await this.baseTXID() };
    const pos = known.max === null || known.max.maxTXID < known.base ? known.base : known.max.maxTXID;
    const txID = pos + 1n;
    this.synced = null;

    this.beginRead();
    let dbHandle: FileHandle | null = null;
    try {
      const commit = this.pageCount();
      if (commit === 0) return null;

      const pageSize = this.pageSize;
      const lockPg = lockPgno(pageSize);

      dbHandle = await open(this.path, 'r');

      // Determine the previous sync state to resume incremental reading.
      let prev = await this.prevSyncInfo(known);
      let snapshotting = prev === null;

      // A sync which resumes needs the header of the WAL, the frame before the
      // point it resumes from, to check that the WAL is still the same one, and
      // the frames after it: only those are read, and only those are held in
      // memory. Reading the WAL whole would cost more with every write until it
      // is checkpointed. Whenever the sync cannot resume, the WAL is read
      // whole, as before.
      const resumeFrom = prev === null ? 0 : prev.walOffset + prev.walSize;
      let walBuf: WALBytes =
        resumeFrom > WALHeaderSize
          ? await this.readWalFrom(resumeFrom - (WALFrameHeaderSize + pageSize))
          : await this.readWalOrEmpty();
      let walPartial = resumeFrom > WALHeaderSize;

      let reader: WALReader | null = null;
      let offset = WALHeaderSize;
      let salt1 = 0;
      let salt2 = 0;
      let pageMap = new Map<number, number>();
      let maxOffset = 0;
      let walCommit = 0;
      let prevCommit = 0;

      if (!snapshotting && prev !== null) {
        reader = makeResumeReader(walBuf, prev.walOffset + prev.walSize, prev.salt1, prev.salt2);
        if (reader === null && walPartial) {
          // The WAL is not the one the last sync read: everything in it counts.
          walBuf = await this.readWalOrEmpty();
          walPartial = false;
        }
        if (reader === null && (await this.checkpointed(pos, prev))) {
          // The WAL was reset by runCheckpoint() right after the previous sync:
          // the database file holds the state at `pos`, and every frame of the
          // new WAL is a change on top of it.
          if (walBuf.length < WALHeaderSize) return null; // no new WAL yet
          reader = makeNextReader(walBuf, (await this.checkpointRecord())!.nextSalt1);
          if (reader !== null) {
            prev = { ...prev, walOffset: WALHeaderSize, walSize: 0, salt1: reader.salt1(), salt2: reader.salt2() };
          }
        }
        if (reader === null) {
          snapshotting = true; // WAL was reset; fall back to a snapshot base
        } else {
          const pm = reader.pageMap();
          pageMap = pm.pageIndex;
          maxOffset = pm.maxOffset;
          walCommit = pm.commit;
          offset = prev.walOffset + prev.walSize;
          salt1 = prev.salt1;
          salt2 = prev.salt2;
          prevCommit = prev.commit;
        }
      }

      const walSize = snapshotting ? 0 : maxOffset > 0 ? maxOffset - offset : 0;

      if (!snapshotting && walSize === 0) {
        return null; // no new WAL pages since the last sync
      }

      if (snapshotting) {
        // Read the WAL from the start to build a full page map for the snapshot.
        offset = WALHeaderSize;
        maxOffset = 0;
        try {
          const full = new WALReader(walBuf);
          const pm = full.pageMap();
          pageMap = pm.pageIndex;
          walCommit = pm.commit;
          maxOffset = pm.maxOffset;
          salt1 = full.salt1();
          salt2 = full.salt2();
        } catch (err) {
          if (!(err instanceof WALEOFError)) throw err;
        }
      }

      const finalCommit = Math.max(commit, walCommit);

      // Stream the LTX output directly to a temp file (no whole-file buffer).
      const dir = this.ltxLevelDir(0);
      await mkdirAll(dir);
      const filename = this.ltxPath(0, txID, txID);
      // A name of its own: two syncs which write the same TXID at once must not write the same file, or the one
      // which publishes first would see its bytes changed by the other.
      const tmp = `${filename}.${randomUUID()}.tmp`;

      // A snapshot covers the WAL up to its last commit frame, so the next
      // sync resumes right after it (not after uncommitted frames).
      const headerWalSize = snapshotting ? (maxOffset > 0 ? maxOffset - WALHeaderSize : 0) : walSize;

      const fh = await open(tmp, 'w');
      const sink = new FileSink(fh);
      const enc = new Encoder(sink);
      try {
      enc.encodeHeader({
        version: 3,
        flags: HeaderFlagNoChecksum,
        pageSize,
        commit: finalCommit,
        minTXID: txID,
        maxTXID: txID,
        timestamp: BigInt(Date.now()),
        preApplyChecksum: 0n,
        walOffset: BigInt(offset),
        walSize: BigInt(headerWalSize),
        walSalt1: salt1,
        walSalt2: salt2,
        nodeID: 0n,
      });

      if (snapshotting) {
        await this.writePagesFromDB(enc, pageSize, finalCommit, lockPg, pageMap, walBuf, dbHandle);
      } else {
        await this.writePagesFromWAL(enc, pageSize, finalCommit, prevCommit, lockPg, pageMap, walBuf, dbHandle);
      }
      enc.close();
      await sink.flush(this.fsync);
      await fh.close();

      if (!(await publish(tmp, filename))) {
        // The TXID is taken: what this instance knew of the local files is out of date.
        await rm(tmp, { force: true }).catch(() => {});
        this.last = null;
        return 'taken';
      }

      // The file is published: it is the newest one, and its header is where the next sync resumes.
      this.last = {
        max: { level: 0, minTXID: txID, maxTXID: txID },
        base: known.base,
        prev: { walOffset: offset, walSize: headerWalSize, salt1, salt2, commit: finalCommit },
        changed: await levelZeroChange(this.ltxLevelDir(0)),
      };

      const bytes = sink.whole();
      if (bytes !== null) this.synced = { txID, bytes };

      return { level: 0, minTXID: txID, maxTXID: txID, size: sink.length, createdAt: Date.now() };
      } catch (err) {
        await fh.close().catch(() => {});
        await rm(tmp, { force: true }).catch(() => {});
        throw err;
      }
    } catch (err) {
      // A sync which failed may have left anything: the next one reads the local files again.
      this.last = null;
      throw err;
    } finally {
      if (dbHandle !== null) await dbHandle.close();
      this.commitRead();
    }
  }

  /** Writes a full snapshot: every committed page, preferring WAL pages. */
  private async writePagesFromDB(
    enc: Encoder,
    pageSize: number,
    commit: number,
    lockPg: number,
    pageMap: Map<number, number>,
    walBuf: WALBytes,
    dbHandle: FileHandle,
  ): Promise<void> {
    for (let pgno = 1; pgno <= commit; pgno++) {
      if (pgno === lockPg) continue;
      enc.encodePage({ pgno, flags: 0 }, await this.readPage(pgno, pageSize, pageMap, walBuf, dbHandle));
    }
  }

  /** Writes an incremental file: changed WAL pages + DB growth pages. */
  private async writePagesFromWAL(
    enc: Encoder,
    pageSize: number,
    commit: number,
    prevCommit: number,
    lockPg: number,
    pageMap: Map<number, number>,
    walBuf: WALBytes,
    dbHandle: FileHandle,
  ): Promise<void> {
    // Sorted page numbers present in the WAL change-set.
    const pgnos = [...pageMap.keys()].sort((a, b) => a - b);
    const lockPgno = lockPg;

    // Add DB growth pages (new pages beyond prevCommit not already in pageMap).
    if (commit > prevCommit) {
      for (let pgno = prevCommit + 1; pgno <= commit; pgno++) {
        if (pgno === lockPgno) continue;
        if (pageMap.has(pgno)) continue;
        pgnos.push(pgno);
      }
    }

    for (const pgno of pgnos) {
      if (pgno === lockPgno) continue;
      // Growth pages (not in pageMap) come directly from the database file.
      if (!pageMap.has(pgno)) {
        const page = new Uint8Array(pageSize);
        await this.readDbPage(dbHandle, page, pgno);
        enc.encodePage({ pgno, flags: 0 }, page);
        continue;
      }
      enc.encodePage({ pgno, flags: 0 }, await this.readPage(pgno, pageSize, pageMap, walBuf, dbHandle));
    }
  }

  /**
   * CheckpointToken describes the position of the last sync for
   * {@link runCheckpoint}. The caller must have synced first. It reads the
   * local cache only, so it can be called from a different thread than the
   * one running the checkpoint.
   */
  async checkpointToken(): Promise<CheckpointToken> {
    const pos = await this.pos();
    const prev = await this.prevSyncInfo(await this.currentState());
    // The frames the last sync covered, all in the WAL with prev's salts.
    const end = prev === null ? 0 : prev.walOffset + prev.walSize;
    const frames = (end - WALHeaderSize) / (this.pageSize + WALFrameHeaderSize);
    return {
      path: this.path,
      txid: String(pos),
      salt1: prev?.salt1 ?? 0,
      salt2: prev?.salt2 ?? 0,
      frames: prev !== null && end > WALHeaderSize && Number.isInteger(frames) ? frames : 0,
    };
  }

  /**
   * Reports whether the WAL was reset by {@link runCheckpoint} right after the
   * sync that wrote the file at `pos` described by `prev`.
   */
  private async checkpointed(
    pos: bigint,
    prev: { salt1: number; salt2: number },
  ): Promise<boolean> {
    const r = await this.checkpointRecord();
    return r !== null && r.txid === pos && r.salt1 === prev.salt1 && r.salt2 === prev.salt2;
  }

  /**
   * Snapshot writes a full-database LTX file at `SnapshotLevel` (9) with
   * MinTXID=1 and MaxTXID equal to the current local position. Returns null if
   * a snapshot would cover no data (empty database).
   */
  snapshot(): Promise<FileInfo | null> {
    return this.exclusive(() => this.snapshotNow());
  }

  private async snapshotNow(): Promise<FileInfo | null> {
    await this.assertComplete();
    const pos = await this.pos();
    // A snapshot adds a local file: the next sync reads the local files again.
    this.invalidate();
    const maxTXID = pos === 0n ? 1n : pos;

    this.beginRead();
    let dbHandle: FileHandle | null = null;
    try {
      const commit = this.pageCount();
      if (commit === 0) return null;

      const pageSize = this.pageSize;
      const lockPg = lockPgno(pageSize);
      dbHandle = await open(this.path, 'r');
      const walBuf = await this.readWalOrEmpty();

      // Build the committed WAL page map for the overlay (may be empty).
      let pageMap = new Map<number, number>();
      let walCommit = 0;
      let salt1 = 0;
      let salt2 = 0;
      if (walBuf.length > 0) {
        try {
          const full = new WALReader(walBuf);
          const pm = full.pageMap();
          pageMap = pm.pageIndex;
          walCommit = pm.commit;
          salt1 = full.salt1();
          salt2 = full.salt2();
        } catch (err) {
          if (!(err instanceof WALEOFError)) throw err;
        }
      }

      // The commit may only be present in the WAL (not yet checkpointed into
      // the main database header), so take the larger of the two.
      const finalCommit = Math.max(commit, walCommit);
      if (finalCommit === 0) return null;

      // Stream the LTX output directly to a temp file (no whole-file buffer).
      const dir = this.ltxLevelDir(9);
      await mkdirAll(dir);
      const filename = this.ltxPath(9, 1n, maxTXID);
      const tmp = `${filename}.tmp`;

      const fh = await open(tmp, 'w');
      const sink = new FileSink(fh);
      const enc = new Encoder(sink);
      try {
        enc.encodeHeader({
          version: 3,
          flags: HeaderFlagNoChecksum,
          pageSize,
          commit: finalCommit,
          minTXID: 1n,
          maxTXID,
          timestamp: BigInt(Date.now()),
          preApplyChecksum: 0n,
          walOffset: BigInt(WALHeaderSize),
          walSize: BigInt(Math.max(0, walBuf.length - WALHeaderSize)),
          walSalt1: salt1,
          walSalt2: salt2,
          nodeID: 0n,
        });
        await this.writePagesFromDB(enc, pageSize, finalCommit, lockPg, pageMap, walBuf, dbHandle);
        enc.close();
        await sink.flush();
        await fh.close();
      } catch (err) {
        await fh.close().catch(() => {});
        await rm(tmp, { force: true }).catch(() => {});
        throw err;
      }

      await rename(tmp, filename);

      const size = (await stat(filename)).size;
      return { level: 9, minTXID: 1n, maxTXID, size, createdAt: Date.now() };
    } finally {
      if (dbHandle !== null) await dbHandle.close();
      this.commitRead();
    }
  }

  /** Reads a single page, preferring the WAL over the database file. */
  private async readPage(
    pgno: number,
    pageSize: number,
    pageMap: Map<number, number>,
    walBuf: WALBytes,
    dbHandle: FileHandle,
  ): Promise<Uint8Array> {
    const off = pageMap.get(pgno);
    if (off !== undefined) {
      const start = off + WALFrameHeaderSize;
      return new Uint8Array(walBuf.subarray(start, start + pageSize));
    }
    const page = new Uint8Array(pageSize);
    await this.readDbPage(dbHandle, page, pgno);
    return page;
  }

  /** Reads the WAL file bytes, returning empty if it does not exist. */
  /**
   * Reads the header of the WAL and its bytes from `start` on: what a sync
   * which resumes there needs, without the bytes in between, and without a
   * buffer of the size of the WAL. Returns the whole WAL when `start` is
   * within its header, and an empty one when there is no WAL.
   */
  private async readWalFrom(start: number): Promise<WALBytes> {
    if (start <= WALHeaderSize) return this.readWalOrEmpty();
    let fh: FileHandle;
    try {
      fh = await open(this.walPath(), 'r');
    } catch (err) {
      // No WAL: nothing was written since the last checkpoint, or the database is not in WAL mode yet.
      if ((err as NodeJS.ErrnoException).code === 'ENOENT') return new Uint8Array(0);
      throw err;
    }
    try {
      const size = (await fh.stat()).size;
      const header = new Uint8Array(Math.min(WALHeaderSize, size));
      if (header.length > 0) await fh.read(header, 0, header.length, 0);
      // A WAL shorter than the point to resume from was reset: its tail is empty, and the caller reads it whole.
      const tail = new Uint8Array(Math.max(0, size - start));
      let read = 0;
      while (read < tail.length) {
        const { bytesRead } = await fh.read(tail, read, tail.length - read, start + read);
        if (bytesRead === 0) break;
        read += bytesRead;
      }
      // The WAL may have grown since its size was read, never shrunk without being reset: what was read is its length.
      return new PartialWAL(start + read < size ? start + read : size, header, start, tail.subarray(0, read));
    } finally {
      await fh.close();
    }
  }

  private async readWalOrEmpty(): Promise<Uint8Array> {
    try {
      return new Uint8Array(await readFile(this.walPath()));
    } catch (err) {
      // No WAL: nothing was written since the last checkpoint, or the database is not in WAL mode yet. Any other
      // failure must not look like one: the file would be built from the database without what is in the WAL.
      if ((err as NodeJS.ErrnoException).code === 'ENOENT') return new Uint8Array(0);
      throw err;
    }
  }

  /** Decodes the header of the max-TXID local L0 file (or null if none). */
  private async prevSyncInfo(
    known: {
      max: { level: number; minTXID: bigint; maxTXID: bigint } | null;
      base: bigint;
      prev?: { walOffset: number; walSize: number; salt1: number; salt2: number; commit: number };
    } | null,
  ): Promise<{
    walOffset: number;
    walSize: number;
    salt1: number;
    salt2: number;
    commit: number;
  } | null> {
    // The header of the file the last sync published, without reading it back.
    if (known?.prev !== undefined) return known.prev;
    const max = known !== null ? known.max : await this.maxFile();
    const base = known !== null ? known.base : await this.baseTXID();
    // After a restore the WAL position of the local files, if any, does not
    // describe the restored database. The first frame of the WAL written by
    // the restore does: resuming after it, the next sync is incremental while
    // that WAL is the current one. Without it, it starts from a snapshot.
    if (max === null || max.maxTXID < base) {
      const r = await this.restoreRecord();
      if (r === null || r.txid !== base) return null;
      return { walOffset: WALHeaderSize, walSize: r.walSize, salt1: r.salt1, salt2: r.salt2, commit: r.commit };
    }
    try {
      // Only the 100-byte header is needed; do not read the whole file.
      const fh = await open(this.ltxPath(max.level, max.minTXID, max.maxTXID), 'r');
      try {
        const buf = new Uint8Array(HeaderSize);
        await readExact(fh, buf, 0);
        const hdr = new Decoder(buf);
        hdr.decodeHeader();
        const h: Header = hdr.Header();
        return {
          walOffset: Number(h.walOffset),
          walSize: Number(h.walSize),
          salt1: h.walSalt1,
          salt2: h.walSalt2,
          commit: h.commit,
        };
      } finally {
        await fh.close();
      }
    } catch {
      return null;
    }
  }

  /** Close releases the internal read-only connection. */
  close(): void {
    this.invalidate();
    if (this.conn !== null) {
      this.conn.close();
      this.conn = null;
    }
  }
}

/**
 * Moves a file which was just written to its name, unless a file is there
 * already: returns whether it was moved. A hard link fails when the name is
 * taken, where a rename would write over it.
 *
 * A file system without hard links has no such operation: a rename there
 * would let two syncs write the same TXID, each told that it did. The sync
 * fails, and says why.
 */
async function publish(tmp: string, filename: string): Promise<boolean> {
  try {
    await link(tmp, filename);
  } catch (err) {
    const code = (err as NodeJS.ErrnoException).code;
    if (code === 'EEXIST') return false;
    if (code === 'EPERM' || code === 'ENOSYS' || code === 'ENOTSUP' || code === 'EOPNOTSUPP' || code === 'EXDEV') {
      throw new DatabaseError(
        `sync: the file system of the local LTX files does not support hard links (${code}), which publish a file without writing over another one: ${nodePath.dirname(filename)}`,
      );
    }
    throw err;
  }
  await rm(tmp, { force: true });
  return true;
}

/** Creates a WALReader positioned at `offset`, or null if it cannot resume. */
function makeResumeReader(walBuf: WALBytes, offset: number, salt1: number, salt2: number): WALReader | null {
  if (walBuf.length === 0) return null;
  if (offset <= WALHeaderSize) {
    // Starting fresh (or before any frames): read from the header.
    try {
      return new WALReader(walBuf);
    } catch {
      return null;
    }
  }
  try {
    // A WAL restarted since the last sync has new salts in its header, even if
    // frames of the old WAL are still on disk past the new ones.
    const hdr = new WALReader(walBuf);
    if (hdr.salt1() !== salt1 || hdr.salt2() !== salt2) return null;
    return WALReader.withOffset(walBuf, offset, salt1, salt2);
  } catch (err) {
    if (err instanceof PrevFrameMismatchError || err instanceof WALEOFError) return null;
    throw err;
  }
}

/**
 * Creates a WALReader from the start of a WAL restarted by a checkpoint, or
 * null if the WAL is not the one that directly followed it (salt-1 is
 * incremented by one on every restart).
 */
function makeNextReader(walBuf: WALBytes, nextSalt1: number): WALReader | null {
  try {
    const r = new WALReader(walBuf);
    return r.salt1() === nextSalt1 ? r : null;
  } catch (err) {
    if (err instanceof WALEOFError) return null;
    throw err;
  }
}

/** Reads exactly `buf.length` bytes into `buf` from `handle` at `position`. */
async function readExact(
  handle: FileHandle,
  buf: Uint8Array,
  position: number,
): Promise<void> {
  let offset = 0;
  while (offset < buf.length) {
    const { bytesRead } = await handle.read(buf, offset, buf.length - offset, position + offset);
    if (bytesRead === 0) throw new DatabaseError('unexpected end of file while reading a page');
    offset += bytesRead;
  }
}
