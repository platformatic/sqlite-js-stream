/**
 * Replica manages replication of a single SQLite database (identified by its
 * `path`) to a ReplicaClient.
 *
 * It reads the database + WAL directly from disk, writes level-0/level-9 LTX
 * files into a local cache, uploads them to the client, tracks the replicated
 * position, and can restore a database by merging LTX files. Mirrors
 * litestream's `replica.go`, but is agnostic to the SQLite driver the
 * application uses.
 *
 * For snapshot consistency it opens its own **independent read-only** SQLite
 * connection (never the application's writable one) to pin the WAL while it
 * reads. A single SQLite connection holds one transaction at a time, so
 * reusing an application `DatabaseSync` handle would merge the read snapshot
 * with the app's writes (and could read uncommitted rows). Keep the app's
 * writer and the library's reader on separate connections to the same file.
 */

import { createReadStream } from 'node:fs';
import { access, mkdir, open, readFile, rename, rm, stat, type FileHandle } from 'node:fs/promises';
import nodePath from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import { setTimeout as sleep } from 'node:timers/promises';

import {
  lockPgno,
  StreamLtxReader,
  StreamingCompactor,
  CompactionLevels,
  nextCompactionAt,
  prevCompactionAt,
  defaultCompactionLevels,
  DefaultL0RetentionCheckIntervalMs,
  type FileInfo,
  type CompactionLevel,
} from './ltx/index.ts';
import {
  LocalDatabase,
  runCheckpoint,
  writeRestoredWAL,
  type CheckpointConnection,
  type CheckpointMode,
  type CheckpointToken,
  type OpenReader,
  type RestoredWAL,
} from './db.ts';
import type { ReplicaClient } from './replica-client.ts';
import { SnapshotLevel } from './replica-client.ts';
import {
  DefaultLeaseRenewalBuffer,
  ErrLeaseNotHeld,
  Lease,
  LeaseExistsError,
  type Leaser,
} from './leaser.ts';
import { FileSink } from './util/fs.ts';
import type { Logger } from './util/logger.ts';
import { noopLogger } from './util/logger.ts';
import {
  DatabaseError,
  ErrGenerationSuperseded,
  ErrReplicaChanging,
  ErrPagedVfsUnavailable,
  ErrReplicaAhead,
  InvalidArgumentError,
  LTXFormatError,
  PageSizeMismatchError,
  SqliteJsStreamError,
} from './errors.ts';
import { loadPagedVfs, PagedRestore, type PagedVfs } from './paged-restore.ts';

export interface RestoreOptions {
  outputPath: string;
  txID?: bigint;
  timestamp?: Date;
}

/** Options for {@link Replica.restorePaged}. */
export interface PagedRestoreOptions {
  /** Restores this transaction instead of the latest. */
  txID?: bigint;
  /** Restores the latest backup created at or before this time instead of the latest. */
  timestamp?: Date;
  /**
   * Restores fully, as {@link Replica.restore} does, when the LTX files to
   * read add up to less than this, in bytes. Defaults to 0.
   */
  minSize?: number;
  /** Pages read with each page a query waits for. Defaults to 32. */
  readAhead?: number;
  /** How long a query waits for a missing page before failing, in milliseconds. Defaults to 30 seconds. */
  timeout?: number;
  /**
   * Called when a page a query waited for is filled, with the number of pages
   * read with it and the time the read took.
   */
  onMiss?: (pgno: number, pages: number, durationMs: number) => void;
}

/** The outcome of {@link Replica.restorePaged}. */
export interface PagedRestoreResult {
  /** Whether the database is restored page by page; false if it was restored fully. */
  paged: boolean;
  /** Why the database was restored fully although large enough: the paged VFS cannot be used. */
  unavailable: ErrPagedVfsUnavailable | null;
  /** The restored TXID. */
  txID: bigint;
  /** Total size of the LTX files of the restore, in bytes. */
  size: number;
  /**
   * Resolves once every page is in the local file. Rejects with
   * `ErrPagedRestoreClosed` if the replica is closed or restored again
   * before. Already resolved after a full restore.
   */
  filled: Promise<void>;
}

/** Options for {@link Replica.follow}, litestream's `restore -f` continuous mode. */
export interface FollowOptions {
  /** Output database path to continuously restore into. */
  outputPath: string;
  /** Milliseconds between polls for new LTX files. Defaults to 1000. */
  intervalMs?: number;
  /** Abort to stop the follow loop. */
  signal?: AbortSignal;
  /**
   * Sidecar file recording the last applied TXID, so a later `follow()` can
   * resume instead of re-restoring. Defaults to `${outputPath}-txid`. Written
   * atomically (temp + rename) after each applied batch. `follow()` refuses to
   * resume when the DB exists but this file is missing (it cannot prove the DB
   * matches the replica and would otherwise corrupt it).
   */
  txidFile?: string;
}

/**
 * Base class for errors thrown by {@link Replica.follow}. Carries a stable,
 * Node-style `code` so callers can branch on the failure without matching
 * message text, and can be caught via `instanceof`.
 */
export class FollowError extends SqliteJsStreamError {
  constructor(code: string, message: string) {
    super(code, message);
    this.name = 'FollowError';
  }
}

/** The database exists but its `-txid` sidecar is missing, so we can't resume. */
export class FollowMissingTxidError extends FollowError {
  constructor(message: string) {
    super('ERR_FOLLOW_DB_WITHOUT_TXID', message);
    this.name = 'FollowMissingTxidError';
  }
}

/** The `-txid` sidecar is present but does not parse as a TXID. */
export class FollowInvalidTxidError extends FollowError {
  constructor(message: string) {
    super('ERR_FOLLOW_INVALID_TXID', message);
    this.name = 'FollowInvalidTxidError';
  }
}

/** The saved TXID is ahead of anything the replica holds; re-restore. */
export class FollowAheadOfLatestError extends FollowError {
  constructor(message: string) {
    super('ERR_FOLLOW_AHEAD_OF_LATEST', message);
    this.name = 'FollowAheadOfLatestError';
  }
}

/** The saved TXID is below the retained window; retention pruned the next file. */
export class FollowDataGapError extends FollowError {
  constructor(message: string) {
    super('ERR_FOLLOW_OLDER_THAN_EARLIEST', message);
    this.name = 'FollowDataGapError';
  }
}

/** Follow was aborted before the initial restore could complete. */
export class FollowAbortedError extends FollowError {
  constructor(message: string) {
    super('ERR_FOLLOW_ABORTED', message);
    this.name = 'FollowAbortedError';
  }
}

export interface SyncStatus {
  localTXID: bigint;
  remoteTXID: bigint;
  inSync: boolean;
}

/**
 * Default highest LTX compaction level (L0 -> L1 -> ... -> L{max}) for the
 * legacy {@link CompactOptions.maxLevel} path. Prefer {@link CompactionLevels}.
 */
export const DefaultMaxCompactionLevel = 3;

export interface CompactOptions {
  /**
   * Destination level to compact into (1..maxLevel). When omitted, the first
   * level (1..maxLevel) that has pending source files is compacted.
   */
  dstLevel?: number;
}

/** Retention/GC policy for pruning old snapshots and compacted files. */
export interface RetentionOptions {
  /**
   * Delete level-9 snapshots older than this many milliseconds. The newest
   * snapshot is always kept. Defaults to 0 (keep all snapshots).
   */
  snapshotRetentionMs?: number;
  /**
   * Keep at least this many newest level-9 snapshots even if they are older
   * than {@link snapshotRetentionMs}. Defaults to 1 (always keep the newest).
   */
  snapshotRetain?: number;
  /**
   * Minimum age (ms) before a level-0 file that has been compacted into level-1
   * is deleted. Defaults to 0 (no L0 time-based GC).
   */
  l0RetentionMs?: number;
}

export interface RetentionResult {
  snapshotsDeleted: number;
  filesDeleted: number;
  /** MaxTXID of the last snapshot that was deleted; files below it are removed. */
  boundary: bigint;
}

/** Returned by compaction scheduling when there is nothing to compact. */
export class ErrNoCompactionError extends SqliteJsStreamError {
  constructor() {
    super('ERR_NO_COMPACTION', 'no files to compact');
    this.name = 'ErrNoCompactionError';
  }
}
export const ErrNoCompaction = new ErrNoCompactionError();

/** Returned when a level was already compacted within its current time bucket. */
export class ErrCompactionTooEarlyError extends SqliteJsStreamError {
  constructor() {
    super('ERR_COMPACTION_TOO_EARLY', 'compaction scheduled too early');
    this.name = 'ErrCompactionTooEarlyError';
  }
}
export const ErrCompactionTooEarly = new ErrCompactionTooEarlyError();

/** Raised when a restore/plan cannot find LTX files at or below the target. */
export class NoMatchingBackupError extends SqliteJsStreamError {
  constructor(message = 'no matching backup files available') {
    super('ERR_NO_MATCHING_BACKUP', message);
    this.name = 'NoMatchingBackupError';
  }
}

/** Base class for errors thrown by {@link Replica.restore}. Carries a stable code. */
export class RestoreError extends SqliteJsStreamError {
  constructor(code: string, message: string) {
    super(code, message);
    this.name = 'RestoreError';
  }
}

/**
 * The replica's LTX files are not contiguous for a restore target, so restoring
 * would silently drop a range of transactions (data-loss signal). Raised for a
 * "latest" restore (`txID = 0`, no timestamp) when the available files have a
 * gap. Preferring a per-target restore (`txID`/`timestamp`) lets you pick a
 * contiguous range instead.
 */
export class RestoreGapError extends RestoreError {
  constructor(message: string) {
    super('ERR_RESTORE_GAP', message);
    this.name = 'RestoreGapError';
  }
}



export interface ReplicaRunOptions {
  /** Milliseconds between syncs. Defaults to 1000. */
  intervalMs?: number;
  /** Abort to stop continuous syncing. */
  signal?: AbortSignal;
  /**
   * Per-level compaction schedule. Defaults to {@link defaultCompactionLevels}.
   * Levels are compacted at most once per wall-clock bucket.
   */
  compactionLevels?: CompactionLevels;
  /**
   * Legacy: max compaction level when {@link compactionLevels} is not given.
   * Defaults to {@link DefaultMaxCompactionLevel}.
   */
  maxLevel?: number;
  /**
   * Legacy: cascade-compact all levels every N ms (disables per-level buckets
   * when set). Defaults to 0 (disabled).
   */
  compactionIntervalMs?: number;
  /** Legacy: run {@link Replica.enforceRetention} every N ms. Defaults to 0. */
  retentionIntervalMs?: number;
  /** Retention policy used by the legacy retention loop. */
  retention?: RetentionOptions;
  /**
   * Milliseconds between level-9 snapshots while running (0 disables).
   * Defaults to 0.
   */
  snapshotIntervalMs?: number;
  /** Time-based snapshot retention (ms) applied after each snapshot. */
  snapshotRetentionMs?: number;
  /** Keep at least this many newest snapshots (default 1). */
  snapshotRetain?: number;
  /**
   * Min age (ms) before a compacted level-0 file is deleted. When > 0 an L0
   * retention pass runs on {@link l0RetentionCheckIntervalMs}. Defaults to 0.
   */
  l0RetentionMs?: number;
  /** How often (ms) to run the L0 time-retention pass. Defaults to 15s. */
  l0RetentionCheckIntervalMs?: number;
}

/** A body of one chunk. */
async function* once(bytes: Uint8Array): AsyncIterable<Uint8Array> {
  yield bytes;
}

/** Constant intervals for compaction levels beyond the 4-level default. */
const HIGHER_LEVEL_INTERVAL_MS = 3_600_000;

/** Default intervals for levels 1..3 (matches litestream's defaults). */
const DEFAULT_LEVEL_INTERVALS = [30_000, 300_000, 3_600_000];

/** Builds a CompactionLevels covering levels 0..max with sane intervals. */
function compactionLevelsForMax(max: number): CompactionLevels {
  const arr: CompactionLevel[] = [];
  for (let i = 0; i <= max; i++) {
    const intervalMs =
      i === 0 ? 0 : (DEFAULT_LEVEL_INTERVALS[i - 1] ?? HIGHER_LEVEL_INTERVAL_MS);
    arr.push({ level: i, intervalMs });
  }
  return new CompactionLevels(arr);
}

/** Replica replicates a single database (by path) to a ReplicaClient. */
export class Replica {
  readonly path: string;
  readonly client: ReplicaClient;
  private logger: Logger;
  private posValue: bigint | null = null;
  private db: LocalDatabase | null = null;
  private opening: Promise<LocalDatabase> | null = null;
  private compactionLevelsValue: CompactionLevels = defaultCompactionLevels();
  private leaserValue: Leaser | null = null;
  private leasePrimary = true;
  private leaseCurrent: Lease | null = null;
  private leaseTimer: NodeJS.Timeout | null = null;
  private runActive = false;
  private openReader: OpenReader | undefined;
  private fsync: boolean;
  private supersededError: ErrGenerationSuperseded | null = null;
  // The paged restore filling the database, if any, and the paged VFS once loaded
  private paged: PagedRestore | null = null;
  private pagedVfs: PagedVfs | null = null;

  constructor(
    path: string,
    client: ReplicaClient,
    logger: Logger = noopLogger,
    options: {
      maxLevel?: number;
      compactionLevels?: CompactionLevels;
      leaser?: Leaser;
      openReader?: OpenReader;
      /**
       * The position of the replica, when the caller already knows it: the
       * TXID that `registerGeneration()` of the client returned for this
       * writer. {@link pos} then answers it without scanning the replica, so
       * the first sync does not list its levels. It must be the position the
       * replica has now, and no other writer may be able to move it: a lower
       * one makes the next sync upload over files the replica has, a higher
       * one makes it skip transactions. Without it, or after a restore, the
       * position is read from the replica.
       */
      position?: bigint;
      /**
       * Whether a sync fsyncs the level-0 file it writes locally before
       * uploading it. Defaults to true. A sync returns once the replica has
       * the file, so the fsync protects one thing: a file which was written
       * and not uploaded yet when the machine stops, and which the next sync
       * uploads. Without it such a file may be empty or cut short after a
       * power loss or a kernel crash, and it must not be uploaded: turn it off
       * only where the database and its local files do not outlive the
       * machine, or are thrown away and restored from the replica after it
       * stopped. A crash of the process alone loses nothing either way.
       */
      fsync?: boolean;
    } = {},
  ) {
    this.path = path;
    this.client = client;
    this.logger = logger;
    if (options.position !== undefined) {
      if (typeof options.position !== 'bigint' || options.position < 0n) {
        throw new TypeError('position must be a non-negative bigint');
      }
      this.posValue = options.position;
    }
    if (options.compactionLevels) {
      this.compactionLevelsValue = options.compactionLevels;
    } else if (options.maxLevel !== undefined) {
      this.maxCompactionLevel = options.maxLevel;
    }
    if (options.leaser) {
      this.leaserValue = options.leaser;
      // A leaser is not held until acquired, so a fresh replica starts as a
      // follower until {@link run} (or an explicit acquire) makes it primary.
      this.leasePrimary = false;
    }
    this.openReader = options.openReader;
    this.fsync = options.fsync ?? true;
  }

  /** Leaser optionally bounds this replica to a single primary across hosts. */
  get leaser(): Leaser | null {
    return this.leaserValue;
  }

  set leaser(leaser: Leaser | null) {
    this.leaserValue = leaser;
    // Mirror the constructor: a newly set leaser is not held until acquired.
    // While running, {@link run} owns the primary state.
    if (!this.runActive) this.leasePrimary = leaser === null;
  }

  /**
   * IsPrimary reports whether this replica may currently write. Always true
   * when no {@link Leaser} is configured; false while another host holds the
   * lease. Updated by {@link run}.
   */
  isPrimary(): boolean {
    return this.leasePrimary;
  }

  /**
   * The error that stopped this replica because a higher writer generation was
   * registered on its fenced client, or null. Once set, every write operation
   * (`sync`, `snapshot`, compaction, retention) fails with it.
   */
  get superseded(): ErrGenerationSuperseded | null {
    return this.supersededError;
  }

  /**
   * @internal Throws if this replica was superseded, or if a leaser is set but
   * this replica does not hold it.
   */
  private assertCanWrite(): void {
    if (this.supersededError !== null) throw this.supersededError;
    if (this.leaserValue !== null && !this.leasePrimary) {
      throw new ErrLeaseNotHeld();
    }
  }

  /** Records a fenced-write rejection so the replica stops writing. */
  private noteSuperseded(err: unknown): void {
    if (this.supersededError === null && isGenerationSuperseded(err)) {
      this.supersededError = err;
      this.logger.error('replica superseded by a newer generation; stopping writes', err);
    }
  }

  /** Per-level compaction schedule. Defaults to {@link defaultCompactionLevels}. */
  get compactionLevels(): CompactionLevels {
    return this.compactionLevelsValue;
  }

  set compactionLevels(levels: CompactionLevels) {
    this.compactionLevelsValue = levels;
  }

  /** Highest non-snapshot compaction level this replica will produce. */
  get maxCompactionLevel(): number {
    return this.compactionLevelsValue.maxLevel();
  }

  set maxCompactionLevel(level: number) {
    this.compactionLevelsValue = compactionLevelsForMax(level);
  }

  /**
   * Lazily opens the local database reader (cached). While a paged restore
   * fills the database, its pages are filled before they are read, and the
   * default reader connection opens it through the paged VFS: a read of a
   * missing page then fails, where it would return zeros otherwise.
   */
  private async localDb(): Promise<LocalDatabase> {
    if (this.db !== null) return this.db;
    // Calls which overlap while it opens get the same instance: the local files are for one instance to write.
    this.opening ??= this.openLocal().finally(() => {
      this.opening = null;
    });
    return this.opening;
  }

  private async openLocal(): Promise<LocalDatabase> {
    const vfs = this.paged !== null ? this.pagedVfs : null;
    const openReader: OpenReader | undefined =
      this.openReader ?? (vfs !== null ? (path) => new DatabaseSync(vfs.databaseUri(path), { readOnly: true }) : undefined);
    const db = await LocalDatabase.open(this.path, openReader, { fsync: this.fsync });
    const paged = this.paged;
    if (paged !== null) db.setPageLoader((pgno) => paged.load(pgno));
    this.db = db;
    return db;
  }

  /** Pos returns the current replicated position (max level-0 maxTXID). */
  async pos(): Promise<bigint> {
    if (this.posValue === null) {
      this.posValue = await this.calcPos();
    }
    return this.posValue;
  }

  /**
   * CalcPos finds the maximum TXID on the replica across all levels. Since
   * compaction moves the newest data to higher levels and prunes level-0, the
   * position must be derived from every level (and any snapshot).
   */
  async calcPos(): Promise<bigint> {
    // A client which computes it more cheaply than a listing of each level.
    if (this.client.maxTXID !== undefined) return this.client.maxTXID();
    let max = 0n;
    for (let level = 0; level <= SnapshotLevel; level++) {
      for await (const info of this.client.ltxFiles({ level, seek: 0n, useMetadata: false })) {
        if (info.maxTXID > max) max = info.maxTXID;
      }
    }
    return max;
  }

  /**
   * LocalPos returns the local cached position (max local level-0 maxTXID).
   * It is 0 when a paged restore of the database did not finish, and no paged
   * restore of this replica is filling it: the database is incomplete, and
   * must be restored again.
   */
  async localPos(): Promise<bigint> {
    const db = await this.localDb();
    if (this.paged === null && (await db.incomplete())) return 0n;
    return db.pos();
  }

  /**
   * Sync builds a level-0 LTX file locally (if there are new WAL changes) and
   * uploads any pending local files to the client. Returns the file that was
   * written locally, or null if there was nothing new to do.
   */
  async sync(): Promise<FileInfo | null> {
    this.assertCanWrite();
    await this.client.init();
    const db = await this.localDb();
    const info = await db.sync();
    // The bytes of a small file which was just written: its upload does not read it back.
    const written = info !== null ? db.takeSynced(info.maxTXID) : null;
    // A file which was just written is the newest one: the local position is
    // not read again from the local files.
    const dbPos = info !== null ? info.maxTXID : await db.pos();
    const remotePos = await this.pos();

    // Local TXIDs the replica already has would never be uploaded.
    if (info !== null && dbPos <= remotePos) {
      throw new ErrReplicaAhead(dbPos, remotePos);
    }

    for (let txID = remotePos + 1n; txID <= dbPos; txID = (await this.pos()) + 1n) {
      await this.uploadLtxFile(0, txID, txID, info !== null && txID === info.maxTXID ? written : null);
      this.posValue = txID;
    }
    return info;
  }

  /**
   * Checkpoint syncs (and uploads) the pending WAL frames, then checkpoints the
   * WAL with `mode` through `conn` and records that the next WAL continues from
   * the synced position, so the next {@link sync} writes an incremental file
   * instead of a full snapshot. It is {@link prepareCheckpoint} followed by
   * {@link runCheckpoint}, for applications that write and replicate on the
   * same thread.
   *
   * It is meant for applications that disable `wal_autocheckpoint` and decide
   * when checkpoints run. `conn` must be the application's connection that
   * writes the database (for example its `DatabaseSync`), with no open
   * transaction: the WAL is recognized as the one that directly followed the
   * checkpoint only when the connection that starts it is the one that reset
   * the WAL. Do not call it concurrently with {@link sync} or {@link run}.
   *
   * Returns true when the WAL was fully checkpointed right after the sync and
   * the continuation was recorded: the next sync is incremental if the next
   * WAL is started by `conn`. It returns false when a commit landed between
   * the sync and the checkpoint, or a reader kept the WAL busy: the next sync
   * resumes in the old WAL if it was not reset, or falls back to a snapshot if
   * it was. A WAL reset in any other way (a `PRAGMA wal_checkpoint` run
   * directly by the application, an automatic checkpoint, or a new WAL started
   * by another connection) also falls back to a snapshot.
   */
  async checkpoint(conn: CheckpointConnection, mode: CheckpointMode = 'TRUNCATE'): Promise<boolean> {
    return runCheckpoint(conn, await this.prepareCheckpoint(), mode);
  }

  /**
   * PrepareCheckpoint syncs (and uploads) the pending WAL frames and returns a
   * JSON-serializable token describing the synced position, to pass to
   * {@link runCheckpoint} on the thread that owns the writing connection. No
   * {@link sync} of this database may run until `runCheckpoint` returns.
   */
  async prepareCheckpoint(): Promise<CheckpointToken> {
    await this.sync();
    return (await this.localDb()).checkpointToken();
  }

  /** SyncAndWait uploads all pending LTX files; harmless if already synced. */
  async syncAndWait(): Promise<void> {
    await this.sync();
  }

  /**
   * Run continuously drives the replica until `signal` is aborted. It syncs on
   * `intervalMs`, compacts per level on each level's wall-clock bucket, takes
   * snapshots on `snapshotIntervalMs`, and enforces retention. Errors are logged
   * and the loop keeps going, so a transient failure does not stop replication.
   * The exception is {@link ErrGenerationSuperseded}: a fenced client reported
   * that a newer writer took over, so the loop stops, releases the lease and
   * rejects with that error.
   *
   * Compaction mirrors litestream: each level is compacted at most once per
   * bucket (see {@link CompactionLevels}); the legacy `compactionIntervalMs`
   * cascades all levels on a fixed interval instead.
   */
  async run(opt: ReplicaRunOptions = {}): Promise<void> {
    const { intervalMs = 1000, signal } = opt;
    if (opt.maxLevel !== undefined) this.maxCompactionLevel = opt.maxLevel;

    const levels = opt.compactionLevels ?? this.compactionLevels;
    const useLegacyCompaction = (opt.compactionIntervalMs ?? 0) > 0;
    const compactionIntervalMs = opt.compactionIntervalMs ?? 0;
    const retentionIntervalMs = opt.retentionIntervalMs ?? 0;
    const snapshotIntervalMs = opt.snapshotIntervalMs ?? 0;
    const l0RetentionMs = opt.l0RetentionMs ?? 0;
    const l0RetentionCheckIntervalMs =
      opt.l0RetentionCheckIntervalMs ?? DefaultL0RetentionCheckIntervalMs;

    // Try to acquire the lease up front. If held by another host we become a
    // follower and poll until it is available. Without a leaser we are primary.
    this.runActive = true;
    const leaser = this.leaserValue;
    let primary = leaser === null;
    if (leaser !== null) {
      try {
        this.leaseCurrent = await leaser.acquireLease();
        primary = true;
        this.scheduleLeaseRenewal();
      } catch (err) {
        if (err instanceof LeaseExistsError) {
          this.logger.debug('lease held elsewhere; running as follower', err);
          primary = false;
        } else {
          this.runActive = false;
          throw err;
        }
      }
    }
    this.leasePrimary = primary;

    let lastCompaction = 0;
    let lastRetention = 0;
    let snapshotNext =
      snapshotIntervalMs > 0 ? nextCompactionAt(Date.now(), snapshotIntervalMs) : Infinity;
    let l0RetentionNext = l0RetentionMs > 0 ? Date.now() + l0RetentionCheckIntervalMs : Infinity;

    // Per-level next-bucket times (litestream-style scheduling).
    const levelNext = new Map<number, number>();
    if (!useLegacyCompaction) {
      for (const lvl of levels.toArray()) {
        if (lvl.level > 0 && lvl.intervalMs > 0) {
          levelNext.set(lvl.level, nextCompactionAt(Date.now(), lvl.intervalMs));
        }
      }
    }

    while (!signal?.aborted) {
      const now = Date.now();

      // Follower management: poll to acquire the lease. The primary never
      // renews here — a dedicated timer ({@link scheduleLeaseRenewal}) renews it
      // independently of the loop cadence, so a large `intervalMs` cannot let the
      // lease expire.
      if (leaser !== null && !primary) {
        try {
          this.leaseCurrent = await leaser.acquireLease();
          primary = true;
          this.leasePrimary = true;
          this.scheduleLeaseRenewal();
        } catch (err) {
          if (!(err instanceof LeaseExistsError)) {
            this.logger.error('lease acquire error', err);
          }
          await sleep(intervalMs, undefined, { signal });
          continue;
        }
      }

      // Only the primary (or a leaser-less replica) performs writes.
      if (leaser === null || primary) {
        try {
          await this.sync();
        } catch (err) {
          if (!isGenerationSuperseded(err)) this.logger.error('replica sync error', err);
        }
      }
      if (signal?.aborted || this.supersededError !== null) break;

      if (leaser !== null && !primary) {
        await sleep(intervalMs, undefined, { signal });
        continue;
      }

      // Compaction.
      if (useLegacyCompaction) {
        if (compactionIntervalMs > 0 && now - lastCompaction >= compactionIntervalMs) {
          try {
            await this.compact();
          } catch (err) {
            this.logger.error('replica compaction error', err);
          }
          lastCompaction = Date.now();
        }
      } else {
        for (const [level, next] of levelNext) {
          if (now >= next) {
            try {
              await this.compactDB(level, now);
            } catch (err) {
              if (err !== ErrNoCompaction && err !== ErrCompactionTooEarly) {
                this.logger.error('replica compaction error', err);
              }
            }
            levelNext.set(level, nextCompactionAt(now, levels.level(level).intervalMs));
          }
        }
      }

      // Snapshot + snapshot retention.
      if (snapshotIntervalMs > 0 && now >= snapshotNext) {
        try {
          await this.compactSnapshot(now, snapshotIntervalMs);
          const retention = opt.snapshotRetentionMs ?? 0;
          if (retention > 0 || (opt.snapshotRetain ?? 0) > 0) {
            await this.enforceSnapshotRetention(now, retention, opt.snapshotRetain ?? 0);
          }
        } catch (err) {
          this.logger.error('replica snapshot error', err);
        }
        snapshotNext = nextCompactionAt(now, snapshotIntervalMs);
      }

      // Retention (legacy interval-driven or L0 time-based).
      if (retentionIntervalMs > 0 && now - lastRetention >= retentionIntervalMs) {
        try {
          await this.enforceRetention(opt.retention ?? {});
        } catch (err) {
          this.logger.error('replica retention error', err);
        }
        lastRetention = Date.now();
      }
      if (l0RetentionMs > 0 && now >= l0RetentionNext) {
        try {
          await this.enforceL0RetentionByTime(now, l0RetentionMs);
        } catch (err) {
          this.logger.error('replica l0 retention error', err);
        }
        l0RetentionNext = now + l0RetentionCheckIntervalMs;
      }

      if (signal?.aborted || this.supersededError !== null) break;
      try {
        await sleep(intervalMs, undefined, { signal });
      } catch {
        break; // aborted during the sleep
      }
    }

    // Stop the renewal timer and release the lease so another host can take
    // over promptly.
    this.stopLeaseRenewal();
    if (leaser !== null && this.leaseCurrent !== null) {
      try {
        await leaser.releaseLease(this.leaseCurrent);
      } catch (err) {
        this.logger.debug('lease release error', err);
      }
      this.leaseCurrent = null;
      this.leasePrimary = false;
    }
    this.runActive = false;

    // A superseded writer must not keep retrying: surface the error.
    if (this.supersededError !== null) throw this.supersededError;
  }

  /**
   * Schedules the next lease renewal to fire just before expiry, independent of
   * the run-loop cadence. Reschedules after every successful renewal.
   */
  private scheduleLeaseRenewal(): void {
    this.stopLeaseRenewal();
    if (this.leaserValue === null || this.leaseCurrent === null) return;
    const delay = Math.max(
      100,
      this.leaseCurrent.expiresAt - DefaultLeaseRenewalBuffer - Date.now(),
    );
    this.leaseTimer = setTimeout(() => {
      this.leaseTimer = null;
      void this.renewLeaseLoop();
    }, delay);
  }

  /** Renews the lease and reschedules; reverts to follower if we lost it. */
  private async renewLeaseLoop(): Promise<void> {
    if (!this.runActive || this.leaserValue === null || this.leaseCurrent === null) return;
    try {
      this.leaseCurrent = await this.leaserValue.renewLease(this.leaseCurrent);
      this.leasePrimary = true;
      this.scheduleLeaseRenewal();
    } catch (err) {
      if (err instanceof ErrLeaseNotHeld) {
        this.logger.debug('lost lease; reverting to follower', err);
        this.leasePrimary = false;
        this.leaseCurrent = null;
        this.stopLeaseRenewal();
      } else {
        // Transient error: retry shortly rather than letting the lease expire.
        this.logger.error('lease renew error', err);
        this.scheduleLeaseRenewal();
      }
    }
  }

  /** Cancels any pending lease renewal. */
  private stopLeaseRenewal(): void {
    if (this.leaseTimer !== null) {
      clearTimeout(this.leaseTimer);
      this.leaseTimer = null;
    }
  }

  /** Snapshot writes and uploads a level-9 full-database LTX file. */
  async snapshot(): Promise<FileInfo | null> {
    this.assertCanWrite();
    const info = await (await this.localDb()).snapshot();
    if (info) {
      await this.uploadLtxFile(9, info.minTXID, info.maxTXID);
    }
    return info;
  }

  /** SyncStatus reports the local and remote positions. */
  async syncStatus(): Promise<SyncStatus> {
    const localTXID = await this.localPos();
    const remoteTXID = await this.calcPos();
    return { localTXID, remoteTXID, inSync: localTXID === remoteTXID };
  }

  /**
   * Uploads a single local LTX file to the client. `bytes` are the bytes of
   * the file when the caller holds them: the file is then not read.
   */
  private async uploadLtxFile(
    level: number,
    minTXID: bigint,
    maxTXID: bigint,
    bytes: Uint8Array | null = null,
  ): Promise<FileInfo> {
    if (bytes !== null) {
      let info: FileInfo;
      try {
        info = await this.client.writeLtxFile({ level, minTXID, maxTXID }, once(bytes));
      } catch (err) {
        this.noteSuperseded(err);
        throw err;
      }
      this.logger.debug('ltx file uploaded', { level, minTXID, maxTXID, size: info.size });
      return info;
    }
    const p = (await this.localDb()).ltxPath(level, minTXID, maxTXID);
    // Stream the local LTX file straight to the client (no whole-file buffer).
    const stream = createReadStream(p);
    let info: FileInfo;
    try {
      info = await this.client.writeLtxFile(
        { level, minTXID, maxTXID },
        stream as unknown as AsyncIterable<Uint8Array>,
      );
    } catch (err) {
      // A client that failed before reading the body leaves the stream open.
      // Its pending open may still fail (the cache can be removed meanwhile).
      stream.on('error', () => {});
      stream.destroy();
      this.noteSuperseded(err);
      throw err;
    }
    this.logger.debug('ltx file uploaded', { level, minTXID, maxTXID, size: info.size });
    return info;
  }

  /**
   * EnsureExists restores the local database if it is missing, or incomplete
   * because a paged restore of it did not finish.
   */
  async ensureExists(): Promise<void> {
    if (this.paged !== null) return;
    try {
      await access(this.path);
      if (!(await (await this.localDb()).incomplete())) return;
    } catch {
      /* missing; restore below */
    }
    await this.restore({ outputPath: this.path });
  }

  /**
   * Restore reconstructs a SQLite database at `outputPath` from LTX files.
   *
   * By default it restores the **latest** backup. You can restore to a specific
   * point-in-time by passing exactly one of `txID` (a transaction boundary) or
   * `timestamp` (the latest backup created at/before the given time), not both.
   */
  async restore(opt: RestoreOptions): Promise<void> {
    if (!opt.outputPath) throw new InvalidArgumentError('output path required');
    const { txID, timestampMs } = restoreTarget(opt);
    const plan = await calcRestorePlan(this.client, txID, timestampMs);
    if (plan.length === 0) throw new NoMatchingBackupError();
    await this.restorePlan(plan, opt.outputPath);
  }

  /**
   * RestorePaged restores the replica's own database page by page, on demand,
   * with the SQLite VFS of `@platformatic/sqlite-js-stream-paged-vfs`. It
   * resolves once the database can be opened, long before it is downloaded.
   *
   * Open the database with the VFS, with the URI returned by `databaseUri()`
   * of that package, from another thread than the one which called this
   * method: a query that reads a page not downloaded yet waits until it is
   * downloaded, on demand, while the other pages are downloaded in the
   * background. The thread which called this method serves those requests,
   * so it must never query the database itself while it is incomplete. Every
   * connection that writes to the database must use the VFS.
   *
   * Replicating goes on as usual meanwhile: {@link sync} and {@link snapshot}
   * download the pages they read first, and retention keeps the files the
   * restore still reads. `filled` resolves once every page is in the file.
   * Closing the replica, or restoring it again, stops the restore and leaves
   * the database incomplete: {@link localPos} is then 0, and {@link sync}
   * fails with `ErrIncompleteDatabase`, until it is restored again. The same
   * holds after a crash during the restore.
   *
   * It restores fully, as {@link restore} does, when the files to read are
   * smaller than `minSize`, or when the paged VFS cannot be used (it is not
   * installed, or cannot load on this platform). The result tells which.
   */
  async restorePaged(opt: PagedRestoreOptions = {}): Promise<PagedRestoreResult> {
    const { txID, timestampMs } = restoreTarget(opt);
    const plan = await calcRestorePlan(this.client, txID, timestampMs);
    if (plan.length === 0) throw new NoMatchingBackupError();
    const size = plan.reduce((total, info) => total + info.size, 0);
    const restored = plan[plan.length - 1].maxTXID;
    const minSize = opt.minSize ?? 0;

    let unavailable: ErrPagedVfsUnavailable | null = null;
    if (size >= minSize && this.pagedVfs === null) {
      try {
        this.pagedVfs = await loadPagedVfs();
      } catch (err) {
        if (!(err instanceof ErrPagedVfsUnavailable)) throw err;
        unavailable = err;
        this.logger.warn('cannot restore page by page, restoring fully', { path: this.path, err });
      }
    }

    const vfs = this.pagedVfs;
    if (size < minSize || vfs === null) {
      await this.restorePlan(plan, this.path);
      return { paged: false, unavailable, txID: restored, size, filled: Promise.resolve() };
    }

    this.stopPaged();
    this.closeLocal();
    const marker = (await this.localDb()).pagedPath();
    this.closeLocal();
    await mkdir(nodePath.dirname(this.path), { recursive: true });

    const paged = await PagedRestore.start({
      vfs,
      client: this.client,
      plan,
      path: this.path,
      marker,
      logger: this.logger,
      readAhead: opt.readAhead,
      timeout: opt.timeout,
      onMiss: opt.onMiss,
    });

    try {
      const wal = await writeRestoredWAL(this.path, paged.pageSize, paged.pageCount);
      // Set first, so that the local database reads through it
      this.paged = paged;
      await this.resetLocal(restored, wal);
    } catch (err) {
      this.stopPaged();
      paged.close();
      throw err;
    }

    const settle = (): void => {
      if (this.paged !== paged) return;
      this.paged = null;
      this.db?.setPageLoader(null);
    };
    paged.filled.then(settle, (err) => {
      settle();
      if ((err as { code?: string }).code !== 'ERR_PAGED_RESTORE_CLOSED') {
        this.logger.error('a paged restore failed; the database is incomplete', { path: this.path, err });
      }
    });
    void paged.fill();

    return { paged: true, unavailable: null, txID: restored, size, filled: paged.filled };
  }

  /** Stops the paged restore filling the database, if any. */
  private stopPaged(): void {
    const paged = this.paged;
    if (paged === null) return;
    this.paged = null;
    this.db?.setPageLoader(null);
    paged.close();
  }

  /** Restores the files of `plan` into `outputPath`. */
  private async restorePlan(plan: FileInfo[], outputPath: string): Promise<void> {
    const self = nodePath.resolve(outputPath) === nodePath.resolve(this.path);
    if (self) this.stopPaged();

    await mkdir(nodePath.dirname(outputPath), { recursive: true });
    const tmp = `${outputPath}.tmp`;

    let fh: FileHandle | null = null;
    const sources: Array<{ destroy?: () => void }> = [];
    try {
      fh = await open(tmp, 'w');

      // The first plan file is the base (a snapshot). Stream its pages
      // sequentially into the output, then overlay each later file's pages by
      // offset, so a later version of a page wins. Peak memory stays bounded by
      // one page buffer + the (small) page index, never the whole DB.
      const openReader = (info: FileInfo): Promise<StreamLtxReader> => this.openStreamReader(info, sources);

      const base = await openReader(plan[0]);
      await base.readHeader();
      const pageSize = base.Header().pageSize;
      let commit = base.Header().commit;
      await writeSnapshotToFile(fh, base, pageSize, commit);
      await base.verify();

      for (let i = 1; i < plan.length; i++) {
        const reader = await openReader(plan[i]);
        await reader.readHeader();
        const hdr = reader.Header();
        if (hdr.pageSize !== pageSize) {
          throw new PageSizeMismatchError(`mismatched page sizes: ${pageSize} != ${hdr.pageSize}`);
        }
        commit = hdr.commit;
        await overlayPagesToFile(fh, reader, pageSize);
        await reader.verify();
      }

      // The final database size is the last file's committed page count.
      await fh.truncate(commit * pageSize);
      await fh.sync();
      await fh.close();
      fh = null;

      // A WAL left by a previous database at this path would be replayed on top
      // of the restored one.
      await rm(`${outputPath}-wal`, { force: true });
      await rm(`${outputPath}-shm`, { force: true });
      await rename(tmp, outputPath);

      // Restoring the replicated database itself: the local cache belongs to the
      // previous database, and the next sync continues after the restored TXID,
      // incrementally from the WAL written here while it is the current one.
      // The database is complete, even if a paged restore of it did not finish.
      if (self) {
        const wal = await writeRestoredWAL(outputPath, pageSize, commit);
        await this.resetLocal(plan[plan.length - 1].maxTXID, wal);
        await rm((await this.localDb()).pagedPath(), { force: true });
      }
    } catch (err) {
      if (fh !== null) await fh.close().catch(() => {});
      await rm(tmp, { force: true }).catch(() => {});
      throw err;
    } finally {
      // Release any not-yet-drained input streams (avoids leaking fds/connections
      // on a corrupt/truncated backup). Destroying an ended stream is a no-op.
      for (const s of sources) {
        try {
          s.destroy?.();
        } catch {
          /* ignore */
        }
      }
    }
  }

  /**
   * Follow continuously restores new LTX files into {@link FollowOptions.outputPath},
   * keeping a read-only replica of the database up to date with the primary.
   *
   * On the first call (no output DB yet, or the replica is empty) it restores the
   * latest backup as the base, then polls (every {@link FollowOptions.intervalMs})
   * and applies any newly replicated LTX files as they appear. It records the
   * applied TXID in a `-txid` sidecar after each batch so a later `follow()` can
   * resume, and the loop runs until {@link FollowOptions.signal} is aborted.
   *
   * The restored database must only be opened **read-only**; writing to it while
   * follow runs will conflict with the pages we overlay.
   */
  async follow(opt: FollowOptions): Promise<void> {
    const { outputPath, signal } = opt;
    if (!outputPath) throw new InvalidArgumentError('output path required');
    const intervalMs = opt.intervalMs ?? 1000;
    const txidPath = opt.txidFile ?? `${outputPath}-txid`;
    if (intervalMs < 1) throw new InvalidArgumentError('intervalMs must be >= 1');

    // Determine the resume point. We must know the last applied TXID so we only
    // apply files that come strictly after it. If the DB is missing we do a
    // fresh latest restore; if it exists we require the -txid sidecar to know
    // where to resume (otherwise we cannot prove the file matches the replica).
    let currentMax: bigint;
    let pageSize: number;

    const dbExists = await statSafe(outputPath);
    const txidExists = await statSafe(txidPath);

    if (!dbExists) {
      const plan = await this.waitForInitialRestore(outputPath, intervalMs, signal);
      currentMax = plan[plan.length - 1].maxTXID;
      await writeTxidFile(txidPath, currentMax);
      pageSize = await readDbPageSize(outputPath);
    } else {
      if (!txidExists) {
        throw new FollowMissingTxidError(
          `database ${outputPath} exists but ${txidPath} is missing; ` +
            'delete the database and re-run follow',
        );
      }
      const saved = await readTxidFile(txidPath);
      if (saved === null) throw new FollowInvalidTxidError(`invalid TXID in ${txidPath}`);
      currentMax = saved;
      pageSize = await readDbPageSize(outputPath);
      await this.validateResumePoint(currentMax, outputPath, txidPath);
    }

    // Poll and apply new files until aborted. Batches are applied atomically-ish:
    // overlay pages, truncate, fsync, THEN advance the -txid sidecar. If we crash
    // mid-batch the sidecar is stale and the next run re-applies the same files
    // (LTX files are immutable and page content is deterministic, so this is safe).
    while (!signal?.aborted) {
      let batch: FileInfo[] = [];
      try {
        batch = await this.collectFollowBatch(currentMax);
      } catch (err) {
        // No listing could tell which files are part of the replica: nothing is applied, and nothing is
        // skipped, the next poll lists again from the same TXID.
        if (!(err instanceof ErrReplicaChanging)) throw err;
        this.logger.warn('follow: the replica is changing, retrying at the next poll', { err });
      }
      if (batch.length > 0) {
        currentMax = await this.applyFollowBatch(outputPath, batch, currentMax, pageSize);
        await writeTxidFile(txidPath, currentMax);
      }
      if (signal?.aborted) break;
      try {
        await sleep(intervalMs, undefined, { signal });
      } catch {
        break; // aborted during the sleep
      }
    }
  }

  /**
   * Guards a follow() resume against an inconsistent state: if the saved TXID is
   * ahead of every TXID the replica holds, the DB/sidecar cannot be trusted and
   * must be re-restored. (A saved TXID below the retained window is caught later
   * as a data gap in {@link collectFollowBatch}.)
   */
  private async validateResumePoint(saved: bigint, outputPath: string, txidPath: string): Promise<void> {
    // The highest TXID of the replica is its position
    const latestMax = await this.calcPos();
    if (latestMax !== 0n && saved > latestMax) {
      throw new FollowAheadOfLatestError(
        `saved TXID ${hexTxid(saved)} is ahead of the latest snapshot ` +
          `(${hexTxid(latestMax)}); delete ${outputPath} and ${txidPath} then re-restore`,
      );
    }
  }

  /**
   * Waits for the first backup to appear on an empty replica, then restores it
   * as the follow base. Returns the plan that was applied.
   */
  private async waitForInitialRestore(
    outputPath: string,
    intervalMs: number,
    signal?: AbortSignal,
  ): Promise<FileInfo[]> {
    for (;;) {
      if (signal?.aborted) throw new FollowAbortedError('aborted before the initial restore');
      try {
        const plan = await calcRestorePlan(this.client, 0n);
        await this.restore({ outputPath });
        return plan;
      } catch (err) {
        if (signal?.aborted) throw err;
        // An empty replica, and one whose generations changed during every listing, are the only cases we
        // retry; anything else is a real error.
        if (!(err instanceof NoMatchingBackupError) && !(err instanceof ErrReplicaChanging)) {
          throw err;
        }
        if (err instanceof ErrReplicaChanging) this.logger.warn('follow: the replica is changing, retrying the initial restore', { err });
        await sleep(intervalMs, undefined, { signal });
      }
    }
  }

  /**
   * Returns the contiguous run of LTX files (across all compaction levels) that
   * extend the applied position `currentMax`, in application order. Prefers the
   * highest (most compacted) level for a range and stops at the first gap. Throws
   * if the very next file (currentMax + 1) is missing, e.g. retention pruned it.
   */
  private async collectFollowBatch(currentMax: bigint): Promise<FileInfo[]> {
    let candidates: FileInfo[] = [];
    if (this.client.ltxFilesAbove !== undefined) {
      // A client which lists the levels at once, under one state of the replica
      candidates = await this.client.ltxFilesAbove({ after: currentMax, useMetadata: false });
    } else {
      for (let level = 0; level <= SnapshotLevel; level++) {
        for await (const info of this.client.ltxFiles({ level, seek: 0n, useMetadata: false })) {
          if (info.maxTXID <= currentMax) continue;
          candidates.push(info);
        }
      }
    }
    candidates.sort((a, b) =>
      a.minTXID !== b.minTXID ? (a.minTXID < b.minTXID ? -1 : 1) : b.level - a.level,
    );

    const batch: FileInfo[] = [];
    let cursor = currentMax;
    const seen: Array<[bigint, bigint]> = [];
    for (const info of candidates) {
      if (info.maxTXID <= cursor) continue;
      if (info.minTXID > cursor + 1n) {
        if (batch.length === 0) {
          throw new FollowDataGapError(
            `saved TXID ${hexTxid(currentMax)} is older than the earliest ` +
              'retained snapshot; retention has pruned the required history; delete the ' +
              'database and re-restore',
          );
        }
        break;
      }
      if (seen.some(([lo, hi]) => lo <= info.minTXID && info.maxTXID <= hi)) continue;
      batch.push(info);
      cursor = info.maxTXID;
      seen.push([info.minTXID, info.maxTXID]);
    }
    return batch;
  }

  /**
   * Applies a contiguous batch of LTX files to the existing `outputPath` DB by
   * overlaying each file's pages (a later page wins) and truncating to the final
   * commit size. Returns the TXID now applied.
   */
  private async applyFollowBatch(
    outputPath: string,
    batch: FileInfo[],
    currentMax: bigint,
    pageSize: number,
  ): Promise<bigint> {
    const sources: Array<{ destroy?: () => void }> = [];
    let fh: FileHandle | null = null;
    let commit = 0;
    let appliedMax = currentMax;
    try {
      fh = await open(outputPath, 'r+');
      for (const info of batch) {
        const reader = await this.openStreamReader(info, sources);
        await reader.readHeader();
        const hdr = reader.Header();
        if (hdr.pageSize !== pageSize) {
          throw new PageSizeMismatchError(`mismatched page sizes: ${pageSize} != ${hdr.pageSize}`);
        }
        commit = hdr.commit;
        await overlayPagesToFile(fh, reader, pageSize);
        await reader.verify();
        appliedMax = info.maxTXID;
      }
      await fh.truncate(commit * pageSize);
      await fh.sync();
      await fh.close();
      fh = null;
    } catch (err) {
      if (fh !== null) await fh.close().catch(() => {});
      throw err;
    } finally {
      for (const s of sources) {
        try {
          s.destroy?.();
        } catch {
          /* ignore */
        }
      }
    }
    return appliedMax;
  }

  /** Opens a streaming LTX reader over a plan file from the client. */
  private async openStreamReader(
    info: FileInfo,
    sources?: Array<{ destroy?: () => void }>,
  ): Promise<StreamLtxReader> {
    const rc = await this.client.openLtxFile({
      level: info.level,
      minTXID: info.minTXID,
      maxTXID: info.maxTXID,
      offset: 0,
      size: 0,
    });
    if (sources && typeof (rc as { destroy?: unknown }).destroy === 'function') {
      sources.push({ destroy: () => (rc as { destroy: () => void }).destroy() });
    }
    return new StreamLtxReader(rc as unknown as AsyncIterable<Uint8Array>);
  }

  /**
   * Discards the local LTX cache and records `txID` as the local position, so
   * that the next sync writes `txID + 1`: incrementally from the WAL `wal`
   * written by the restore while it is the current one, from a snapshot of
   * the database otherwise.
   */
  private async resetLocal(txID: bigint, wal: RestoredWAL | null): Promise<void> {
    this.closeLocal();
    const db = await this.localDb();
    await rm(db.ltxDir(), { recursive: true, force: true });
    await mkdir(db.ltxLevelDir(0), { recursive: true });
    await db.recordRestore(txID, wal);
    this.posValue = null;
  }

  /**
   * Close releases any internal database connection, and stops the paged
   * restore filling the database, if any: the database stays incomplete.
   */
  close(): void {
    this.stopPaged();
    this.closeLocal();
  }

  /** Closes the local database reader. */
  private closeLocal(): void {
    if (this.db !== null) {
      this.db.close();
      this.db = null;
    }
  }

  /**
   * Compact merges source LTX files into the next level. If `dstLevel` is
   * given, compacts that level; otherwise compacts the first level (1..max)
   * that has pending source files. Returns the written file, or null if there
   * was nothing to compact.
   */
  async compact(options: CompactOptions = {}): Promise<FileInfo | null> {
    this.assertCanWrite();
    if (options.dstLevel !== undefined) {
      if (options.dstLevel < 1 || options.dstLevel > this.maxCompactionLevel) return null;
      return this.compactLevel(options.dstLevel);
    }
    for (let dst = 1; dst <= this.maxCompactionLevel; dst++) {
      const info = await this.compactLevel(dst);
      if (info) return info;
    }
    return null;
  }

  /**
   * CompactLevel compacts pending files at `dstLevel - 1` into a single file at
   * `dstLevel`. It streams readers (local cache preferred, client fallback),
   * writes the result locally via a file-backed sink, uploads it to the client,
   * and returns the new file's metadata. Source files are left in place; GC is
   * performed by {@link enforceRetention}.
   */
  async compactLevel(dstLevel: number): Promise<FileInfo | null> {
    this.assertCanWrite();
    if (dstLevel < 1 || dstLevel > this.maxCompactionLevel) return null;
    const srcLevel = dstLevel - 1;

    // Determine the max TXID already present at the destination level; only
    // source files after it remain to be compacted.
    let dstMax = 0n;
    for await (const info of this.client.ltxFiles({ level: dstLevel, seek: 0n, useMetadata: false })) {
      if (info.maxTXID > dstMax) dstMax = info.maxTXID;
    }
    const seek = dstMax + 1n;

    const sources: FileInfo[] = [];
    for await (const info of this.client.ltxFiles({ level: srcLevel, seek, useMetadata: false })) {
      sources.push(info);
    }
    if (sources.length === 0) return null;

    let minTXID = sources[0].minTXID;
    let maxTXID = sources[0].maxTXID;
    for (const info of sources) {
      if (info.minTXID < minTXID) minTXID = info.minTXID;
      if (info.maxTXID > maxTXID) maxTXID = info.maxTXID;
    }
    if (minTXID < seek) {
      throw new LTXFormatError(
        `compaction source ${minTXID}..${maxTXID} overlaps the destination max ${dstMax}`,
      );
    }

    const cleanup: Array<{ destroy?: () => void }> = [];
    const readers: StreamLtxReader[] = [];
    const db = await this.localDb();
    // A compacted file joins the local ones: the next sync reads them again.
    db.invalidate();
    const outPath = db.ltxPath(dstLevel, minTXID, maxTXID);
    const tmpPath = `${outPath}.tmp`;
    await mkdir(nodePath.dirname(outPath), { recursive: true });
    const fh = await open(tmpPath, 'w');
    try {
      for (const info of sources) {
        readers.push(await this.openSourceReader(info, cleanup));
      }

      const sink = new FileSink(fh);
      const compactor = new StreamingCompactor(sink, readers);
      await compactor.compact();
      const cHeader = compactor.Header();
      if (cHeader.pageSize !== (await this.localDb()).pageSize) {
        throw new PageSizeMismatchError(
          `compacted page size ${cHeader.pageSize} does not match database ${(await this.localDb()).pageSize}`,
        );
      }
      await sink.flush();
      await fh.close();

      await rename(tmpPath, outPath);

      const size = (await stat(outPath)).size;
      await this.uploadLtxFile(dstLevel, minTXID, maxTXID);
      return { level: dstLevel, minTXID, maxTXID, size, createdAt: Date.now() };
    } catch (err) {
      await fh.close().catch(() => {});
      await rm(tmpPath, { force: true }).catch(() => {});
      throw err;
    } finally {
      for (const s of cleanup) {
        try {
          s.destroy?.();
        } catch {
          /* ignore */
        }
      }
    }
  }

  /**
   * CompactDB compacts `dstLevel` if it is time to do so and there is pending
   * source data. Mirrors litestream's `Store.CompactDB`: it refuses to re-compact
   * within the level's current time bucket (throws {@link ErrCompactionTooEarly})
   * and skips when there is nothing to do (throws {@link ErrNoCompaction}).
   */
  async compactDB(dstLevel: number, now: number): Promise<FileInfo | null> {
    this.assertCanWrite();
    if (dstLevel === SnapshotLevel) return this.compactSnapshot(now, 0);
    const lvl = this.compactionLevels.level(dstLevel);
    const prevAt = prevCompactionAt(now, lvl.intervalMs);
    const dstInfo = await this.maxLTXFileInfo(dstLevel);
    if (dstInfo && dstInfo.createdAt > prevAt) throw ErrCompactionTooEarly;

    const srcLevel = this.compactionLevels.prevLevel(dstLevel);
    const srcInfo = await this.maxLTXFileInfo(srcLevel);
    if (srcInfo && dstInfo && srcInfo.maxTXID <= dstInfo.minTXID) throw ErrNoCompaction;

    const info = await this.compactLevel(dstLevel);
    if (info === null) throw ErrNoCompaction;
    return info;
  }

  /**
   * CompactSnapshot takes a level-9 snapshot if it is time to do so and the
   * database has advanced past the current snapshot. Mirrors `Store.CompactDB`
   * for the snapshot level.
   */
  async compactSnapshot(now: number, intervalMs: number): Promise<FileInfo | null> {
    this.assertCanWrite();
    const prevAt = prevCompactionAt(now, intervalMs);
    const dstInfo = await this.maxLTXFileInfo(SnapshotLevel);
    if (dstInfo && dstInfo.createdAt > prevAt) throw ErrCompactionTooEarly;
    const pos = await (await this.localDb()).pos();
    if (dstInfo && dstInfo.maxTXID !== 0n && dstInfo.maxTXID >= pos) throw ErrNoCompaction;
    return this.snapshot();
  }

  /** MaxLTXFileInfo returns the highest-TXID file at a level, or null. */
  async maxLTXFileInfo(level: number): Promise<FileInfo | null> {
    let max: FileInfo | null = null;
    for await (const info of this.client.ltxFiles({ level, seek: 0n, useMetadata: false })) {
      if (max === null || info.maxTXID > max.maxTXID) max = info;
    }
    return max;
  }

  /**
   * EnforceRetention prunes old snapshots and superseded files.
   *
   * 1. Snapshots older than `snapshotRetentionMs` are deleted (the newest is
   *    always kept; `snapshotRetain` may cap how many newest are kept).
   * 2. The resulting snapshot boundary is cascaded down through levels 0..max:
   *    any file whose maxTXID is below the oldest retained snapshot's maxTXID
   *    is deleted (it is superseded by that snapshot).
   * 3. Level-0 files that have been compacted into a higher level and are older
   *    than `l0RetentionMs` are deleted (except the newest, the live head).
   */
  async enforceRetention(options: RetentionOptions = {}): Promise<RetentionResult> {
    this.assertCanWrite();
    const now = Date.now();
    const snapshotRetentionMs = options.snapshotRetentionMs ?? 0;
    const snapshotRetain = options.snapshotRetain ?? 0;
    const l0RetentionMs = options.l0RetentionMs ?? 0;

    const { deleted: snapshotsDeleted, boundary } = await this.enforceSnapshotRetention(
      now,
      snapshotRetentionMs,
      snapshotRetain,
    );

    let filesDeleted = 0;
    if (boundary > 0n) {
      for (let level = 0; level <= this.maxCompactionLevel; level++) {
        filesDeleted += await this.enforceRetentionByTXID(level, boundary);
      }
    }
    filesDeleted += await this.enforceL0RetentionByTime(now, l0RetentionMs);

    return { snapshotsDeleted, filesDeleted, boundary };
  }

  /**
   * EnforceSnapshotRetention deletes snapshots older than `retentionMs` and
   * returns the boundary (max maxTXID of the deleted snapshots). The newest
   * snapshot is always kept; `retain` may keep additional newest snapshots.
   */
  async enforceSnapshotRetention(
    now: number,
    retentionMs: number,
    retain = 0,
  ): Promise<{ deleted: number; boundary: bigint }> {
    this.assertCanWrite();
    const snapshots = await this.listRemoteLevel(SnapshotLevel);
    snapshots.sort((a, b) => (a.maxTXID < b.maxTXID ? -1 : a.maxTXID > b.maxTXID ? 1 : 0));
    if (snapshots.length === 0) return { deleted: 0, boundary: 0n };

    const cutoff = retentionMs > 0 ? now - retentionMs : 0;
    let retained = snapshots.filter((s) => !(retentionMs > 0 && s.createdAt < cutoff));
    const newest = snapshots[snapshots.length - 1];
    if (!retained.includes(newest)) retained.push(newest);
    retained.sort((a, b) => (a.maxTXID < b.maxTXID ? -1 : a.maxTXID > b.maxTXID ? 1 : 0));
    if (retain > 0 && retained.length > retain) retained = retained.slice(retained.length - retain);

    const retainedSet = new Set(retained);
    const deletedFiles = await this.deleteFiles(snapshots.filter((s) => !retainedSet.has(s)));

    let boundary = 0n;
    for (const d of deletedFiles) if (d.maxTXID > boundary) boundary = d.maxTXID;
    return { deleted: deletedFiles.length, boundary };
  }

  /**
   * EnforceRetentionByTXID deletes files at `level` with maxTXID below `txID`,
   * always keeping at least one file. Returns the number deleted.
   */
  async enforceRetentionByTXID(level: number, txID: bigint): Promise<number> {
    this.assertCanWrite();
    if (txID <= 0n) return 0;
    const files = await this.listRemoteLevel(level);
    files.sort((a, b) => (a.maxTXID < b.maxTXID ? -1 : a.maxTXID > b.maxTXID ? 1 : 0));
    if (files.length === 0) return 0;

    const last = files[files.length - 1];
    const deletedFiles = files.filter((f) => f.maxTXID < txID);
    if (deletedFiles.length > 0 && deletedFiles[deletedFiles.length - 1] === last) {
      deletedFiles.pop(); // always keep at least one file
    }
    return (await this.deleteFiles(deletedFiles)).length;
  }

  /**
   * EnforceL0RetentionByTime deletes level-0 files that have been compacted into
   * a higher level and are older than `l0RetentionMs`. It never deletes the
   * newest level-0 file (the live head) and preserves contiguous L0 coverage by
   * stopping at the first file that is not old enough.
   */
  async enforceL0RetentionByTime(now: number, l0RetentionMs: number): Promise<number> {
    this.assertCanWrite();
    const l0 = await this.listRemoteLevel(0);
    l0.sort((a, b) => (a.maxTXID < b.maxTXID ? -1 : a.maxTXID > b.maxTXID ? 1 : 0));
    if (l0.length === 0) return 0;

    const newest = l0[l0.length - 1];
    const coverers: FileInfo[] = [];
    for (let level = 1; level <= this.maxCompactionLevel; level++) {
      for await (const info of this.client.ltxFiles({ level, seek: 0n, useMetadata: false })) {
        coverers.push(info);
      }
    }

    const threshold = now - l0RetentionMs;
    const deletedFiles: FileInfo[] = [];
    for (const info of l0) {
      if (info === newest) continue; // never delete the live head
      if (info.createdAt > threshold) break; // preserve contiguous L0 coverage
      if (this.isCoveredByHigherLevel(info, coverers)) deletedFiles.push(info);
    }
    return (await this.deleteFiles(deletedFiles)).length;
  }

  /** Returns true if `info` is fully contained in a file at a higher level. */
  private isCoveredByHigherLevel(info: FileInfo, coverers: FileInfo[]): boolean {
    for (const g of coverers) {
      if (g.level <= info.level) continue;
      if (g.minTXID <= info.minTXID && info.maxTXID <= g.maxTXID) return true;
    }
    return false;
  }

  /** Lists LTX files at a remote level. */
  private async listRemoteLevel(level: number): Promise<FileInfo[]> {
    const out: FileInfo[] = [];
    for await (const info of this.client.ltxFiles({ level, seek: 0n, useMetadata: false })) {
      out.push(info);
    }
    return out;
  }

  /**
   * Deletes files from the client and the local cache, except those a paged
   * restore still reads. Returns the deleted files.
   */
  private async deleteFiles(candidates: FileInfo[]): Promise<FileInfo[]> {
    const paged = this.paged;
    const files = paged === null ? candidates : candidates.filter((f) => !paged.reads(f));
    if (files.length < candidates.length) {
      this.logger.debug('keeping ltx files a paged restore reads', { count: candidates.length - files.length });
    }
    if (files.length === 0) return files;
    this.logger.debug('deleting ltx files', { count: files.length });
    try {
      await this.client.deleteLtxFiles(files);
    } catch (err) {
      this.noteSuperseded(err);
      throw err;
    }
    const db = await this.localDb();
    for (const f of files) {
      const p = db.ltxPath(f.level, f.minTXID, f.maxTXID);
      await rm(p, { force: true }).catch(() => {});
    }
    // Local files are gone: the next sync reads the ones which are left.
    db.invalidate();
    return files;
  }

  /**
   * Opens a streaming LTX reader for a source file, preferring the local cache
   * and falling back to the client. Collects cleanup callbacks for the streams.
   */
  private async openSourceReader(
    info: FileInfo,
    cleanup: Array<{ destroy?: () => void }>,
  ): Promise<StreamLtxReader> {
    const db = await this.localDb();
    const localPath = db.ltxPath(info.level, info.minTXID, info.maxTXID);
    try {
      await access(localPath);
      const s = createReadStream(localPath);
      cleanup.push({ destroy: () => s.destroy() });
      return new StreamLtxReader(s as unknown as AsyncIterable<Uint8Array>);
    } catch {
      /* fall back to the client */
    }
    const rc = await this.client.openLtxFile({
      level: info.level,
      minTXID: info.minTXID,
      maxTXID: info.maxTXID,
      offset: 0,
      size: 0,
    });
    if (typeof (rc as { destroy?: unknown }).destroy === 'function') {
      cleanup.push({ destroy: () => (rc as { destroy: () => void }).destroy() });
    }
    return new StreamLtxReader(rc as unknown as AsyncIterable<Uint8Array>);
  }
}

/**
 * Returns true for {@link ErrGenerationSuperseded}, also when thrown by a copy
 * of this module loaded by a backend package (compared by `code`).
 */
function isGenerationSuperseded(err: unknown): err is ErrGenerationSuperseded {
  return (
    err instanceof ErrGenerationSuperseded ||
    (err instanceof Error && (err as { code?: unknown }).code === 'ERR_GENERATION_SUPERSEDED')
  );
}

/**
 * CalcRestorePlan returns LTX files to apply, in order, to reconstruct a
 * database up to a point-in-time target. It prefers the latest level-9 snapshot
 * at or before the target as the base, then appends contiguous files across all
 * compaction levels (0..maxLevel) that extend the range.
 *
 * Exactly one of `txID` (0 = latest) or `timestampMs` (ms since epoch) targets
 * the restore point; passing both is an error. When `timestampMs` is set, only
 * files created **before** it are eligible and clients are queried with
 * `useMetadata: true` so `createdAt` is accurate.
 *
 * For the "latest" restore (`txID = 0`, no timestamp) a non-contiguous file set
 * is a data-loss signal and raises {@link RestoreGapError} rather than
 * silently restoring a partial database.
 */
export async function calcRestorePlan(
  client: ReplicaClient,
  txID: bigint,
  timestampMs?: number,
): Promise<FileInfo[]> {
  if (txID < 0n) throw new InvalidArgumentError('txID must be >= 0');
  if (txID !== 0n && timestampMs !== undefined) {
    throw new InvalidArgumentError('cannot restore by both txID and timestamp');
  }
  if (timestampMs !== undefined && Number.isNaN(timestampMs)) {
    throw new InvalidArgumentError('invalid timestamp');
  }

  // For timestamp-based restore we query with useMetadata so `createdAt` is the
  // accurate object creation time (S3 metadata), not just the listing time.
  const useMetadata = timestampMs !== undefined;

  /** True if `info` is at/before the requested restore point. */
  const beforeTarget = (info: FileInfo): boolean => {
    if (txID !== 0n && info.maxTXID > txID) return false;
    if (timestampMs !== undefined && info.createdAt >= timestampMs) return false;
    return true;
  };

  const plan: FileInfo[] = [];
  let currentMax = 0n;

  // Pick the latest level-9 snapshot at or before the target as the base.
  let base: FileInfo | null = null;
  for await (const info of client.ltxFiles({ level: SnapshotLevel, seek: 0n, useMetadata })) {
    if (!beforeTarget(info)) continue;
    if (!base || info.maxTXID > base.maxTXID || (info.maxTXID === base.maxTXID && info.createdAt > base.createdAt)) {
      base = info;
    }
  }
  if (base) {
    plan.push(base);
    currentMax = base.maxTXID;
  }

  // Collect candidate files from every compaction level (0..SnapshotLevel-1).
  // Compaction moves data to higher levels, so a TXID range may be represented
  // by a file at any level; gather them all and prefer the highest level first.
  let candidates: FileInfo[] = [];
  if (client.ltxFilesAbove !== undefined && txID === 0n && timestampMs === undefined) {
    // The latest backup, with a client which lists the levels at once: the
    // files which end at or below the base are skipped below, so they are
    // not asked for. A restore to a point in time lists each level instead,
    // to keep only the files before its target.
    candidates = await client.ltxFilesAbove({ after: currentMax, maxLevel: SnapshotLevel - 1, useMetadata });
  } else {
    for (let level = 0; level < SnapshotLevel; level++) {
      for await (const info of client.ltxFiles({ level, seek: 0n, useMetadata })) {
        if (!beforeTarget(info)) continue;
        candidates.push(info);
      }
    }
  }
  // Order by minTXID, then by higher level (more compacted) first, so a file
  // at a higher level supersedes lower-level files spanning the same range.
  candidates.sort((a, b) => {
    if (a.minTXID !== b.minTXID) return a.minTXID < b.minTXID ? -1 : 1;
    return b.level - a.level;
  });

  const seenRanges: Array<[bigint, bigint]> = [];
  let gap = false;
  for (const info of candidates) {
    if (info.maxTXID <= currentMax) continue; // covered by the base or earlier
    if (info.minTXID > currentMax + 1n) {
      // Non-contiguous: no file continues from currentMax + 1.
      gap = true;
      break;
    }
    // Skip a candidate entirely covered by a higher-level file already in the plan.
    if (seenRanges.some(([lo, hi]) => lo <= info.minTXID && info.maxTXID <= hi)) continue;
    plan.push(info);
    currentMax = info.maxTXID;
    seenRanges.push([info.minTXID, info.maxTXID]);
  }

  if (plan.length === 0) {
    throw new NoMatchingBackupError();
  }
  if (txID !== 0n && currentMax < txID) {
    throw new NoMatchingBackupError();
  }
  // A latest restore must be fully contiguous; a gap means the replica lost data.
  if (txID === 0n && timestampMs === undefined && gap) {
    throw new RestoreGapError(
      `non-contiguous ltx files: contiguous range ends at txID ${currentMax} but the next file starts later`,
    );
  }
  return plan;
}

/**
 * Streams a snapshot's pages (1..commit) into the output file. The lock page
 * is written as a zeroed page (SQLite requires it to exist but never uses it).
 */
async function writeSnapshotToFile(
  fh: FileHandle,
  reader: StreamLtxReader,
  pageSize: number,
  commit: number,
): Promise<void> {
  const lockPg = lockPgno(pageSize);
  const page = new Uint8Array(pageSize);
  const zero = new Uint8Array(pageSize);

  for (let pgno = 1; pgno <= commit; pgno++) {
    if (pgno === lockPg) {
      await writeAllAt(fh, zero, (pgno - 1) * pageSize);
      continue;
    }
    const hdr = await reader.readPage(page);
    if (hdr === null) throw new LTXFormatError(`unexpected end of pages at pgno ${pgno}`);
    if (hdr.pgno !== pgno) {
      throw new LTXFormatError(`unexpected pgno while decoding page: read ${hdr.pgno}, expected ${pgno}`);
    }
    await writeAllAt(fh, page, (pgno - 1) * pageSize);
  }

  // Expect one final read to be the end-of-pages marker.
  if ((await reader.readPage(page)) !== null) {
    throw new LTXFormatError('unexpected page after end of database');
  }
}

/** Overlays an incremental file's pages into the output file at their offsets. */
async function overlayPagesToFile(
  fh: FileHandle,
  reader: StreamLtxReader,
  pageSize: number,
): Promise<void> {
  const page = new Uint8Array(pageSize);
  for (;;) {
    const hdr = await reader.readPage(page);
    if (hdr === null) break;
    await writeAllAt(fh, page, (hdr.pgno - 1) * pageSize);
  }
}

/** Writes all of `bytes` to `handle` at an absolute `position`, looping on partial writes. */
async function writeAllAt(
  handle: FileHandle,
  bytes: Uint8Array,
  position: number,
): Promise<void> {
  let offset = 0;
  while (offset < bytes.length) {
    const { bytesWritten } = await handle.write(
      bytes,
      offset,
      bytes.length - offset,
      position + offset,
    );
    offset += bytesWritten;
  }
}

/** Returns true if `path` exists. */
async function statSafe(path: string): Promise<boolean> {
  try {
    await stat(path);
    return true;
  } catch {
    return false;
  }
}

/** Encodes a TXID as the 16-char lowercase hex used in LTX filenames. */
function hexTxid(txid: bigint): string {
  return txid.toString(16).padStart(16, '0');
}

/** Decodes a (possibly trimmed) 1..16 char hex TXID; null on malformed input. */
function decodeTxid(s: string): bigint | null {
  const t = s.trim();
  if (!/^[0-9a-fA-F]{1,16}$/.test(t)) return null;
  try {
    return BigInt(`0x${t}`);
  } catch {
    return null;
  }
}

/** Reads the last applied TXID from a follow sidecar file, or null if absent/invalid. */
async function readTxidFile(path: string): Promise<bigint | null> {
  try {
    return decodeTxid(await readFile(path, 'utf8'));
  } catch {
    return null;
  }
}

/** Atomically writes the applied TXID to a follow sidecar file (temp + rename). */
async function writeTxidFile(path: string, txid: bigint): Promise<void> {
  const tmp = `${path}.tmp`;
  await mkdir(nodePath.dirname(path), { recursive: true });
  const fh = await open(tmp, 'w');
  try {
    await fh.writeFile(hexTxid(txid) + '\n');
    await fh.sync();
  } finally {
    await fh.close();
  }
  await rename(tmp, path);
}

/** Reads the SQLite page size from a database file header (offset 16, BE 16-bit). */
async function readDbPageSize(path: string): Promise<number> {
  const fh = await open(path, 'r');
  try {
    const buf = Buffer.alloc(4);
    const { bytesRead } = await fh.read(buf, 0, 4, 16);
    if (bytesRead !== 4) throw new DatabaseError(`cannot read database header of ${path}`);
    const raw = buf.readUInt16BE(0);
    // SQLite encodes a 64 KiB page size as 1.
    return raw === 1 ? 65536 : raw;
  } finally {
    await fh.close();
  }
}

/** Validates the restore target of `opt`: a TXID (0 for the latest) or a timestamp. */
function restoreTarget(opt: { txID?: bigint; timestamp?: Date }): { txID: bigint; timestampMs: number | undefined } {
  const txID = opt.txID ?? 0n;
  if (txID < 0n) throw new InvalidArgumentError('txID must be >= 0');
  const timestampMs = opt.timestamp?.getTime();
  if (timestampMs !== undefined && Number.isNaN(timestampMs)) {
    throw new InvalidArgumentError('invalid timestamp');
  }
  if (txID !== 0n && timestampMs !== undefined) {
    throw new InvalidArgumentError('cannot restore by both txID and timestamp');
  }
  return { txID, timestampMs };
}
