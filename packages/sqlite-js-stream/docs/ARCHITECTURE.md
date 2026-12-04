# Architecture

*Adapted from [Litestream](https://github.com/benbjohnson/litestream)'s `docs/ARCHITECTURE.md`
(Apache-2.0). Describes the Node.js/TypeScript port in `sqlite-js-stream`.*

This document explains how `sqlite-js-stream` replicates a SQLite database. It is the high-level
design; see [`LTX_FORMAT.md`](LTX_FORMAT.md) for the on-disk format and the
[`README`](../README.md) for the project status and roadmap.

---

## Overview

SQLite databases are a single file plus (in WAL mode) a `-wal` and a `-shm` file. Replication must
capture the write-ahead log before it is checkpointed away, record enough to reconstruct any point
in time, and upload it somewhere durable.

The core insight (from Litestream): **do not use SQLite's replication or backup API to read the
data.** Instead:

1. Read the `-wal` file and the main database file **directly** (via `fs`),
2. Serialize the changed pages into an **LTX file** (immutable, chronological, checksummed),
3. Upload LTX files to a **replica** destination,
4. **Restore** by replaying a snapshot + level-0 files.

A single long-lived **read transaction** on a `node:sqlite` connection pins a consistent snapshot and
prevents the WAL from being checkpointed past our position.

---

## Components

| Component | Responsibility |
|-----------|----------------|
| **LTX module** (`src/ltx/`) | Encode/decode LTX files; CRC-64 ISO checksums; LZ4 *block* codec; page index; in-memory `Compactor` and streaming `StreamingCompactor`. |
| **WAL module** (`src/wal/`) | Parse SQLite WAL header/frames; verify salt + checksum; produce `pageMap()` (latest committed page offsets). |
| **LocalDatabase** (`src/db.ts`, internal) | Reads a database + `-wal` directly from disk, builds LTX files (base snapshot, incremental L0, level-9 snapshot), and tracks the local position. It holds a short-lived **read-only** `node:sqlite` read transaction to **pin the WAL snapshot** (SQLite won't checkpoint/truncate past an active reader), then reads the files via `fs`. It is an internal implementation detail, not part of the public API. |
| **Replica** (`src/replica.ts`) | Upload level-0/level-9 LTX files to a client; track the replicated position; `restore()`, `follow()`, `ensureExists()`, `syncStatus()`, `compact()`, `enforceRetention()`, `run()`. |
| **ReplicaClient** (`src/replica-client.ts`) | An interface to a storage backend (`LTXFiles`, `OpenLTXFile`, `WriteLTXFile`, `DeleteLTXFiles`, `DeleteAll`). Addons implement this to add upload strategies. |
| **File backend** (`src/backends/file/`) | The simplest backend: store LTX files in `<root>/ltx/<level>/<min>-<max>.ltx`, atomic writes. |
| **Store** (`src/store.ts`) | Coordinate multiple `Replica`s: `syncAll()`, `snapshotAll()`, `compactAll()`, `enforceRetentionAll()`, `run()`. |
| **Addons** (`packages/`) | Upload strategies live as separate workspace packages. Each addon depends on the core `sqlite-js-stream` and registers a URL scheme (e.g. `packages/backend-s3` registers `s3://` and `packages/backend-pg` registers `postgres://` / `postgresql://`). |

> The repository is a **pnpm workspace**: the core package is at the root and
> upload-strategy addons live under `packages/*`. Addons import the `ReplicaClient`
> contract (and `registerReplicaClientFactory`) from the core.

---

## Replication flow

### Replica.sync()

1. Compute the next **transaction ID**: `txID = localPos + 1`, where `localPos` is the max
   `MaxTXID` among local level-0 LTX files.
2. Read the current database commit size (`PRAGMA page_count`) and the WAL file.
3. **First sync** (no local files): write a **full-snapshot base** LTX file with every committed
   page (`MinTXID = MaxTXID = 1`). After a restore into the replica's own path, the first sync
   is incremental instead (see [The first sync after a restore](#the-first-sync-after-a-restore)).
4. **Later syncs**: resume the WAL reader from the previous sync's `WALOffset + WALSize` and salts
   (`WALReader.withOffset`). Build a **page map** of committed pages since then and write an
   **incremental** LTX file (only the changed pages, plus any DB-growth pages). If the WAL has been
   reset (new salts in the WAL header, or a salt/checksum mismatch → `PrevFrameMismatchError`),
   fall back to a new base snapshot, unless `Replica.checkpoint()` recorded that the new WAL
   continues the current position (see below).
5. Write the LTX file atomically to `<db>-litestream/ltx/0/<txID>-<txID>.ltx`.

> **Reading pages.** Each page is read from the WAL (at `pageMap[pgno] + WALFrameHeaderSize`) if it
> appears in the committed WAL page map, otherwise from the main database file. This is what makes
> the read consistent with the pinned read snapshot without copying the whole database.

### Replica.checkpoint()

`checkpoint(conn, mode)` keeps `sync()` incremental across a checkpoint the application controls
(`wal_autocheckpoint` disabled). After a complete checkpoint the database file holds the state of
the last sync, and every frame of the next WAL is a change on top of it, so an incremental file
from offset `WALHeaderSize` of the new WAL is correct. The hard part is proving that the new WAL
is the one that *directly* followed that checkpoint, since SQLite keeps no link between WAL
generations.

The work is split in two so that replication and the writing connection can live on different
threads: `prepareCheckpoint()` (replica side) does step 1 and returns a JSON token
`{ path, txid, salt1, salt2, frames }` read from the local cache; `runCheckpoint(conn, token,
mode)` (writer side, synchronous) does steps 2-4. `checkpoint()` composes the two. No sync may run
between them. The record is a file, and `LocalDatabase.sync()` reads it and the local position from
disk on every call, so a replica on another thread sees it on its next sync.

1. `sync()` (which also uploads), so the position covers every committed frame of the WAL.
2. Run `PRAGMA wal_checkpoint(RESTART)` on `conn`. Its `log` column is the number of frames in the
   WAL: if it equals the frames the last sync covered (`(WALOffset + WALSize - WALHeaderSize) /
   frameSize`), and `busy = 0` and `checkpointed = log`, no commit landed between the sync and
   the checkpoint, and SQLite guarantees that the next writer starts a new WAL.
3. Record `{ txid, salt1, salt2, nextSalt1 = salt1 + 1 }` in `<db>-litestream/checkpoint`.
   SQLite gives a restarted WAL the old salt-1 plus one when the connection writing it has reset
   the WAL before (it picks random salts otherwise), which is why `conn` must be the writing
   connection.
4. For `TRUNCATE`, run `PRAGMA wal_checkpoint(TRUNCATE)` to empty the `-wal` file.

The next `sync()` uses the record only when its resume in the old WAL fails, `txid` is the local
position, the previous file's salts match, and the new WAL header's salt-1 is `nextSalt1`. Every
other reset (a checkpoint run directly, an automatic checkpoint, two resets in a row, a WAL started
by another connection, a crash before the record is written) yields a different salt-1 or no
record, and falls back to a snapshot. Compaction and restore are unchanged.

### Replica.snapshot()

Writes a **level-9** full snapshot LTX file (`MinTXID = 1`, `MaxTXID = current position`) containing
every committed page. Combined with incremental level-0 files this gives point-in-time restore.

### Replica.run()

`Replica.sync()` writes a local level-0 LTX file and then uploads every pending L0 file from
`replicaPos + 1` to `dbPos`, advancing the replicated position (which is the max `MaxTXID` among
level-0 files on the client). `Replica.run({ intervalMs, signal })` loops this continuously until
the `AbortSignal` is aborted: it syncs immediately, waits `intervalMs`, then repeats. A transient
sync error is logged and the loop keeps going. `ErrGenerationSuperseded` is not transient: the loop
stops, releases the lease and rejects with it (see [Fenced writes](#fenced-writes)).

### Replica.restore()

1. `CalcRestorePlan` picks the latest **level-9 snapshot** at or before the target TXID, then the
   contiguous files across all **compaction levels** (0..max) after it, preferring the highest level
   for any given TXID range.
2. Each file is opened via `ReplicaClient.openLtxFile` and decoded with a **streaming** LTX reader
   (`StreamLtxReader`), so the whole file is never held in memory.
3. The snapshot's pages are streamed into the output file in order (the lock page is written as
   zeros). Each later file's pages are then **overlaid** at their page offsets, so a later version of
   a page wins.
4. The output file is truncated to the last file's committed page count and atomically renamed.
5. When the output is the replica's own database, the local LTX cache is discarded and the restored
   TXID `T` becomes the local position (`<db>-litestream/base-txid`), so the next sync uploads
   `T + 1`. See the next section for how that sync stays incremental.

### The first sync after a restore

Without help, the first sync after a restore has no previous file to resume from, and writes a
snapshot of the whole database: the first write after moving a large database to a new host would
take time proportional to its size. The restore avoids it by writing the first WAL of the restored
database itself (`writeRestoredWAL`), for databases in WAL mode (header bytes 18 and 19 are 2):

- a valid WAL header with random salts, then one commit frame holding page 1 as it is in the
  restored file, with the database size as its commit size. The frame changes nothing;
- the record `{ txid: T, salt1, salt2, walSize, commit }` in `<db>-litestream/restore`.

SQLite recovers that WAL when the database is opened, and appends the next commits to it under the
same salts. Any reset of the WAL changes them: a writer restarting a fully checkpointed WAL keeps
salt-1 plus one and picks a new salt-2, a WAL started by another connection after a reset gets
random salts, and a WAL deleted by the last connection closing is created again with random salts.
So while the WAL header has the recorded salts, the frames after the first one are every change
since `T`, even if a partial checkpoint copied some of them into the database file meanwhile.

`prevSyncInfo()` returns the record as the previous sync (`WALOffset = WALHeaderSize`, `WALSize =`
one frame) when the local position is the restored TXID and no local file reaches it, so the
first sync resumes after that frame like any later sync, and falls back to a snapshot when the
salts differ. `checkpointToken()` sees the same position, so `Replica.checkpoint()` works right
after a restore too. The record is used only when its `txid` is the restored one: a record left
by an earlier restore is ignored.

Because restore never materializes the full merged LTX (or the whole DB) in memory, peak memory is
bounded by one page buffer plus the (small) page index, regardless of the database size.

### Replica.restorePaged()

`restorePaged()` (`src/paged-restore.ts`) makes the replica's own database usable before it is
downloaded, with the SQLite VFS of `@platformatic/sqlite-js-stream-paged-vfs`, an optional peer
dependency imported only here. The VFS keeps, for each registered database, a bitmap of the pages
present in a sparse file; a read of a missing page asks the thread that registered the database for
it and waits, and it never fills a page SQLite wrote meanwhile (see that package's README).

1. `CalcRestorePlan` as for a full restore. When its files add up to less than `minSize`, or the
   VFS cannot be loaded, it restores fully instead.
2. The headers of the first and last files give the page size and the final page count. The page
   index of every file (read concurrently) gives, for each page, the file holding its newest
   version and the offset and size of its frame there, kept in typed arrays.
3. The marker `<db>-litestream/paged` is written, the database file and its `-wal`/`-shm` are
   removed, and the database is registered with the VFS, which creates it sparse at its final size.
4. Page 1 and the schema table (a b-tree rooted at page 1, with the overflow pages of its records)
   are filled, walking the b-tree from page 1. The replica's read connection parses the schema and
   runs on the thread that serves the pages, where a read of a missing page fails rather than
   waits: these are the only pages of the database file it reads.
5. The restore writes the first WAL and the restore record, as a full restore does, and resolves.

From then on:

- **Requests.** The VFS asks for a page; it is read with the next frames of the same file, up to
  `readAhead`, in one ranged read, decoded and filled. A page the background fill is reading is
  read again in this smaller read, so that a query never waits for a large one. A failed read is
  retried twice, then the VFS fails the waiting reads with `SQLITE_IOERR_READ`.
- **Background fill.** Passes over the missing pages in page order, grouping them by file into
  ranged reads of at most 4 MiB (spanning frames of superseded pages up to 256 KiB), four at a
  time. Failed reads are retried in the next pass, with a backoff. Pages no file has are filled
  with zeros, as a full restore leaves them. Once the VFS reports every page present, the marker is
  removed and `filled` resolves.
- **Replication.** `LocalDatabase` reads database pages from the file only after the page loader
  made them present: a page being read waits for that read, a missing one is read with read-ahead.
  The replica's read connection opens the database through the VFS. `deleteFiles()` keeps the
  files of the plan until the restore is done, whatever the retention policy.
- **Stopping.** `close()`, or another restore, closes the VFS registration: reads of missing pages
  fail, and `filled` rejects with `ErrPagedRestoreClosed`. The marker stays, as after a crash: a
  replica without a paged restore in progress sees an incomplete database, reports a local
  position of 0, and refuses to `sync()` or `snapshot()` it (`ErrIncompleteDatabase`), so that its
  holes are never uploaded as zeros. A full restore removes the marker once the database is
  complete.

### Replica.follow()

`follow()` is litestream's `restore -f` continuous mode. It first restores the latest backup to
`outputPath`, then polls (default every 1s) and overlays any newly replicated LTX files into that
database, keeping a **read-only** replica up to date with the primary.

- It records the last applied TXID in a `-txid` sidecar (atomically temp+rename) after each batch, so
  a later `follow()` resumes from that point instead of re-restoring. LTX files are immutable and
  page content is deterministic, so re-applying a batch after a crash is idempotent (the stale
  sidecar simply replays the same pages).
- It refuses to resume if the DB exists but the `-txid` sidecar is missing (it can't prove the file
  matches the replica), throws on a malformed sidecar, and throws on a TXID gap (e.g. retention
  pruned the next needed file).
- Resume/inconsistency failures are typed: `FollowMissingTxidError` (`ERR_FOLLOW_DB_WITHOUT_TXID`),
  `FollowInvalidTxidError` (`ERR_FOLLOW_INVALID_TXID`), `FollowAheadOfLatestError`
  (`ERR_FOLLOW_AHEAD_OF_LATEST`), `FollowDataGapError` (`ERR_FOLLOW_OLDER_THAN_EARLIEST`), and
  `FollowAbortedError` (`ERR_FOLLOW_ABORTED`) — all extend `FollowError` and carry a `.code`.
- The restored DB must be opened **read-only**; a writer would conflict with the overlaid pages.

---

## Compaction & retention

Replication writes fresh **level-0** files per sync. To keep the replica from growing without bound
and the restore plan from spanning thousands of tiny files, `Replica.compact()` merges a level's
files into the next level using the streaming compactor (`StreamingCompactor`), and
`Replica.enforceRetention()` prunes superseded files.

### Levels

- **Level 0**: fresh incremental files written by each `sync()`.
- **Levels 1..N** (`maxCompactionLevel`, default 3): compacted files. `compact(dstLevel)` reads the
  pending files at `dstLevel - 1` (after the current max TXID at `dstLevel`) and writes a single
  merged file at `dstLevel` covering the whole TXID range. Later files win for equal page numbers.
- **Level 9**: full-database snapshots written by `snapshot()`.

Compaction is **streaming**: each source is read page-by-page and the merged output is written
straight to a file, so peak memory stays bounded. The output carries the WAL position of the newest
input, so sync can continue incrementally even after level-0 files are pruned.

### Retention / GC

`Replica.enforceRetention({ snapshotRetain, snapshotRetentionMs, l0RetentionMs })`:

1. **Snapshots** past the policy are deleted (keep newest `snapshotRetain`, and/or delete those older
   than `snapshotRetentionMs`; the newest snapshot is always kept).
2. Files whose `MaxTXID` is below the **oldest retained snapshot** are deleted — a snapshot at TXID N
   supersedes every file below N, so those are no longer needed to restore any target within the
   retention window.
3. Files at a lower level that are fully covered by a file at a higher level and are older than
   `l0RetentionMs` are deleted (for example, a compacted level-1 file supersedes its level-0
   sources).

Deletion happens on both the client and the local cache, so the two stay consistent. Because
compaction only deletes a source file after its destination file is written *and uploaded*, a
failure mid-compaction never loses data.

### Scheduling

`Replica.run()` can run `sync()`, `compact()`, and `enforceRetention()` on independent intervals via
`compactionIntervalMs` / `retentionIntervalMs`; `Store.run()` drives the same loop across all
replicas. `Store.compactAll()` / `enforceRetentionAll()` run a single pass over every database.

---

## Position tracking

A **transaction ID** is a sequential counter, not derived from SQLite. The LTX file header carries
`WALOffset`, `WALSize`, `WALSalt1`, `WALSalt2`, so a sync can resume exactly where the previous one
left off, even after a restart.

---

## Distributed leasing

When several replicas share a storage path, only one may write. A `Leaser` (from `src/leaser.ts`)
acquires/renews/releases a `lock.json` lease; `Replica.run()` uses it to choose a **primary**
(writes) vs a **follower** (idle, polls). All storage-write methods (`sync`, `snapshot`, `compact*`,
`enforceRetention*`) are gated on lease ownership, so a secondary can never write.

- `Lease` = `{ generation, expiresAt, owner, etag }`; `etag` is the conditional-write token.
- `acquireLease` uses `If-None-Match: *` when no lease exists and `If-Match: <etag>` when replacing an
  expired one — two racy acquirers cannot both win (one gets `412 PreconditionFailed`).
- `renewLease` uses `If-Match: <etag>` and throws `ErrLeaseNotHeld` on mismatch (we lost it).
- `releaseLease` deletes with `If-Match: <etag>`; missing object = already released.
- A follower polls `acquireLease` each loop; a **dedicated timer** renews the lease before expiry,
  independent of the loop cadence, so a large `intervalMs` cannot let it expire. Losing the lease
  reverts the node to follower. On shutdown the primary stops the timer and releases the lease.

- **File backend** (`FileLeaser`): exclusive-create (`wx`) + content-hash etag — fine for
  local/single-host leases.
- **S3 backend** (`S3Leaser`, addon): real conditional writes via S3 `If-None-Match`/`If-Match`.

### What the lease does *not* do (single-writer semantics)

**This is a backup & disaster-recovery tool for one SQLite database. It is not a distributed
database.** The lease elects a single *writer to storage*, but it never merges, compares, or reconciles
the contents of your databases.

The layer the lease protects is **only** the replication/storage path (so two hosts can't both push LTX
files to the same prefix). It does **not** coordinate writes inside your SQLite files. Each `Replica`
reads **its own local `-wal`**; there is no cross-host write ordering, no consensus, and no merge.

Concretely, if host A has `row id=1 → "X"` and host B has `row id=1 → "Y"` in their *separate* local
databases, and both point at one prefix:

1. Only the **primary** host pushes to S3.
2. The backup records the primary's value (`"X"` if A is primary).
3. The follower's value (`"Y"`) is **never uploaded and never merged** — restore yields exactly one
   host's state, and `"Y"` is unrecoverable from the backup.

SQLite itself serializes writes *within a single DB file* (last commit wins via the WAL). But there is
**no** ordering or coordination across two separate SQLite files on two hosts. A single SQLite file has
one writer by design, so pointing several hosts at one backup prefix only makes sense when they all hold
the **same** logical data.

### When multi-host + lease is correct

- **Standby / DR failover**: every host holds the *same* logical DB (the standby is restored from the
  same backup). The lease picks one writer and gives automatic takeover when the primary's lease
expires.

  > On failover, the standby has a **gap**: it only contains data up to the last backup, not writes the
  > primary made in the last few seconds before it died. Always restore the standby from S3 *before*
  > it takes the lease.

- **Preventing split-brain in the backup**: with a lease, a secondary can never write, so it cannot
  corrupt the shared prefix.

### When it is *not* correct

- **Different data on different hosts sharing one prefix.** Each host should get its own prefix
  (`app/${tenantId}`) so the backups stay separate. Sharing one prefix across divergent DBs interleaves
  their LTX files and corrupts the replica.
- **Horizontal write scaling of one logical dataset.** That requires a client-server database, not
  SQLite + LTX replication.

---

## Fenced writes

A lease elects a writer, but checking "do I still hold the lease?" and uploading are separate steps:
a writer paused between them (GC, stopped VM, partition) can upload after a new writer took over.
Fencing makes the replica itself reject those writes. It is an optional `ReplicaClient` capability,
`registerGeneration(generation: bigint)`, implemented by the PostgreSQL and S3 clients (not the file
client). Both also take a `generation` option.

A writer taking over a database must, in this order: **register** its generation (higher than any
previous one), **restore** (or keep a local copy that is at the replica's latest TXID), then
**write**. Every upload of an older writer either is seen by that restore or is never read.

When a fenced client reports `ErrGenerationSuperseded`, the `Replica` records it (`replica.superseded`)
and every later write operation (`sync`, `snapshot`, `compact*`, `enforce*Retention*`) fails with it
without reaching the client; `run()` stops and rejects with it.

### PostgreSQL

`ltx_generations (prefix, generation)` holds the generation. Registering is an upsert that only
raises it. Every upload and every deletion (`deleteLtxFiles`, `deleteAll`) runs in one transaction
that starts with `SELECT generation … FOR SHARE` and fails if a higher generation is stored, so a
registration waits for the transactions in flight and the following ones fail. Fencing is atomic.

### S3

S3 can't check one object and write another in one request. The protocol uses only conditional
writes (`If-None-Match: *`, `If-Match: <etag>`) and S3's strong read-after-write consistency.

- **`{prefix}/generation.json`** holds `{ generation, fences: [{ generation, txid }] }`
  (decimal strings).
- **Register `g`:** (1) read the object, fail if its generation is above `g`, write it with
  generation `g` conditioned on the ETag read (`If-None-Match: *` if absent), retrying on
  `412`/`409`. (2) List the replica (with the filter below) and take its latest TXID `T`.
  (3) Append the fence `(g, T)`, again conditioned on the ETag, failing if a higher generation
  appeared. Re-registering `g` keeps its first fence. Steps 2 and 3 replace a separate "record `T`
  after the restore" call: the restore that follows reads exactly the files up to `T`.
- **Upload (generation `g`):** `PutObject`/`CompleteMultipartUpload` with `If-None-Match: *`
  and the `ltx-generation: g` metadata. On `412`, `HeadObject` the existing file: a higher
  generation means this writer is superseded; the same generation (a retried upload), or a lower
  one that is still part of the replica, holds the same transactions and is kept; otherwise it is a
  superseded writer's file and is replaced with `If-Match` on its ETag. **Then** the client reads
  `generation.json` and fails with `ErrGenerationSuperseded` if a higher generation is registered.
- **Listing:** a file of generation `h` (0 without `ltx-generation`) ending at `maxTXID` is part of
  the replica unless a fence `(g, T)` has `g > h` and `maxTXID > T`. Only files ending above the
  lowest fence need their generation (`HeadObject`, cached per key and ETag, by each client: an
  object replaced with the same bytes keeps its ETag, so the cache is not shared between clients).
- **Scans of all the levels** (`maxTXID()`, step 2 of a registration, `ltxFilesAbove()`) list the
  `ltx/` prefix once, page by page, with the fences read once before. `maxTXID()` and
  `ltxFilesAbove()` read `generation.json` again afterwards and start over if it changed, up to 5
  times, then fail with `ErrReplicaChanging`: there is no unchecked listing to fall back to, the
  caller retries (`follow()` at its next poll). A registration looks at it again in step 3. The position only needs a maximum: in each page, the
  files above the running maximum are checked from the highest TXID down until one is visible, so
  the others are never asked for their generation. Those generations are always read from the
  store: the TXID becomes a fence, or the position a writer starts from, and the cache can be wrong
  in both directions (a hidden file replaced by a newer writer with the same bytes; a visible file
  deleted, then written again with the same bytes by an older one). The listings use the cache
  only for a generation which leaves the file visible, and read again one which hides it: the
  first case is the one a replacement produces. `ltxFilesAbove({ after })` drops the files
  ending at or below `after` before asking. `registerGeneration()` resolves with the TXID of its
  scan when `generation.json` was the same before and after it: the fence it just recorded, or,
  for a generation registered before, the position `maxTXID()` would return.
- **Deletions** (`deleteLtxFiles`, `deleteAll`) read `generation.json` right before each
  `DeleteObjects` and fail if a higher generation is registered. `deleteAll` keeps
  `generation.json`.

Guarantees:

1. *An upload that resolves is never lost to a takeover.* It landed before the check read
   generation `g`, so any higher generation registered after that, and its step 2 listed the file:
   `T` is at least its `maxTXID`, and no later fence can be lower (each lists the files the previous
   one kept).
2. *A superseded writer's upload is never read with data it does not have.* If it lands after the
   new writer's step 2 and ends above `T`, every listing ignores it once the fence is recorded,
   which happens before `registerGeneration` resolves, so before the new writer's restore. If it
   ends at or below `T`, it only holds transactions that the new writer also restored (the old
   writer's history up to `T` is the replica's), so it is equivalent.
3. *A TXID range is written once per level.* `If-None-Match: *` stops a superseded writer from
   overwriting a newer file; only a newer writer replaces an older, ignored one.
4. A superseded writer learns it on its next upload or deletion; the `Replica` then stops.

Limits:

- **Deletions are best effort.** A `DeleteObjects` sent after the check but executed after a new
  generation registered still applies. If the old writer's retention deletes files the new writer
  restores from (for example level-0 files covered by an old writer's level-1 file that the new
  fence ignores), a later restore can fail with a gap. This needs the old writer to pause between
  a `GetObject` and the next request.
- Between step 1 and step 3 of a registration, readers other than the new writer still see the
  old writer's latest files; once the fence is recorded, those above `T` disappear. They were
  never acknowledged to the old writer (its upload check failed).
- The generations must be unique per writer and only grow. `Leaser` generations restart at 1 after
  a release, so they can't be used as they are.
- Once fencing is used, unfenced writers to the same prefix are generation 0: their files above the
  first fence are ignored.
- Cost: one `GetObject` of `generation.json` per listing and per fenced upload or deletion, and one
  `HeadObject` per listed file above the lowest fence that the client has not seen before.

### Deleting a prefix

`deleteAll()` keeps the generation so that a superseded writer stays fenced, which makes it unfit
to delete replicas for good: a new writer of the same prefix could not register a lower generation.
The static `deletePrefix()` of each client deletes the replica at a prefix and every replica under
`prefix/`, generation and lease records included, optionally fenced on a `generation` (it fails
with `ErrGenerationSuperseded` if a replica has a higher one):

- **PostgreSQL:** one transaction. It locks the matching `ltx_generations` rows `FOR UPDATE` (in
  prefix order), so it waits for the fenced transactions holding them `FOR SHARE`, and fenced
  uploads, deletions and registrations that start meanwhile wait for it. With a generation, it
  fails before deleting anything. It then deletes the rows of `ltx_chunks`, `ltx_files`,
  `ltx_generations` and `ltx_leases`. Given a transaction, it runs in a savepoint.
- **S3:** one listing of `prefix/`, deleting every object with `DeleteObjects` except the
  `generation.json` objects, which are deleted last. With a generation, each replica's
  `generation.json` is read before deleting its first object and again before the final deletion.
  Best effort, like other S3 deletions.
- **File:** the directory is removed.

After the deletion, the former writers are no longer fenced (there is no generation to compare
with), so they must be stopped first. A replica created under the prefix while the deletion runs
may be partly deleted.

---

## Checksums

- **LTX page checksums & file checksum** use **CRC-64 ISO** (`crc64.MakeTable(crc64.ISO)`), matching
  Go's `superfly/ltx`. (The litestream docs' mention of CRC-64 ECMA is stale; the code uses ISO.)
- **SQLite WAL checksums** use the rolling `s0/s1` algorithm, with the byte order selected by the WAL
  magic (`0x377f0682` ⇒ little-endian, `0x377f0683` ⇒ big-endian).

## Errors

Every typed library error extends one base class, [`SqliteJsStreamError`](../src/errors.ts), and
carries a stable, Node-style `code` string. Callers can catch any library error with a single
`instanceof SqliteJsStreamError`, and branch on the precise failure via `err.code` (or `instanceof`
on the specific subclass) instead of matching message text.

| Error | `code` | Meaning |
|-------|--------|---------|
| `NoMatchingBackupError` | `ERR_NO_MATCHING_BACKUP` | No LTX files at/below the target TXID. |
| `PageSizeMismatchError` | `ERR_PAGE_SIZE_MISMATCH` | An incremental file's page size differs from the base. |
| `InvalidArgumentError` | `ERR_INVALID_ARGUMENT` | A required argument is missing/invalid. |
| `LTXError` | `ERR_LTX` | An LTX file could not be read/decoded (carries `op`, `path`, `level`, TXIDs). |
| `LeaseExistsError` | `ERR_LEASE_EXISTS` | The lease is held by another host. |
| `ErrLeaseNotHeld` | `ERR_LEASE_NOT_HELD` | The caller lost/never held the lease. |
| `ErrNoCompactionError` (`ErrNoCompaction`) | `ERR_NO_COMPACTION` | Nothing to compact (singleton; use `===`). |
| `ErrCompactionTooEarlyError` (`ErrCompactionTooEarly`) | `ERR_COMPACTION_TOO_EARLY` | The level was already compacted this bucket (singleton). |
| `FollowError` subclasses | `ERR_FOLLOW_*` | `follow()` resume/inconsistency failures (see [Replica.follow()](#replica-follow)). |
| `LTXFormatError` | `ERR_LTX_FORMAT` | An LTX file is malformed/corrupt (decode/encode/parse/checksum). |
| `WALFormatError` | `ERR_WAL_FORMAT` | A SQLite WAL file is malformed/corrupt. |
| `ReplicaURLError` | `ERR_REPLICA_URL` | A replica URL is malformed or uses an unsupported scheme. |
| `FileReplicaError` | `ERR_FILE_REPLICA` | A local file/backend replica operation failed. |
| `DatabaseError` | `ERR_DATABASE` | A SQLite database file is missing/invalid or unreadable. |
| `ErrGenerationSuperseded` | `ERR_GENERATION_SUPERSEDED` | A fenced upload or deletion was rejected: a higher writer generation is registered (carries `generation`). |
| `ErrReplicaAhead` | `ERR_REPLICA_AHEAD` | `sync()` found the replica ahead of the local database. |

---

## Restrictions & simplifications

- **Snapshot consistency.** `sync()`/`snapshot()` pin a read-only snapshot via a `node:sqlite` read
  transaction on an independent read-only connection so the WAL cannot be checkpointed/truncated
  while the DB + WAL files are read; the pinned reader's `PRAGMA page_count` also reports the commit
  including uncheckpointed WAL pages.
- **Connection sharing constraint.** The library uses a separate read-only connection for pinned
  snapshots and never consumes the application's writable connection. A single SQLite connection
  holds one transaction at a time: reusing the application's `DatabaseSync` handle would merge the
  library's read snapshot with the app's writes (breaking snapshot isolation and letting the library
  read uncommitted rows) and would prevent it from `BEGIN`-ing its pin if the app already had a
  transaction open. The app's writer and the library's reader must be separate connections to the
  same database file.
- **Streaming for large databases.** `sync()`/`snapshot()` read database pages from a file handle one
  at a time and stream the encoded LTX straight to a temp file (`FileSink`), instead of buffering the
  whole DB/WAL. `restore()` streams pages into the output DB rather than buffering every LTX file. The
  S3 addon uploads objects larger than 5 MiB with the multipart API so the upload is never buffered
  either. The WAL is still read in full (it is small relative to the database).
- LZ4 **compression** is a byte-identical TypeScript port of Go's `pierrec/lz4/v4` Fast block
  compressor, so files we write match Go's `superfly/ltx` encoder exactly (validated against the Go
  goldens in CI's `interop-go` job). `lz4js` is retained only for LZ4 block **decompression**, which
  need not be byte-identical.
- **Write format is modern LTX.** We write `superfly/ltx v0.5.2` LTX files with compaction levels
  0..9 (snapshots at level 9) under `ltx/{level}/{min}-{max}.ltx`, exactly matching current
  litestream. We deliberately do **not** read legacy v0.3.x generation backups
  (`generations/…/snapshots|wal/*.lz4`); the LZ4 frame codec and generation-listing interfaces that
  would be needed are intentionally omitted.
- **Single-writer semantics (important).** This is a backup/DR tool for **one** SQLite database, not
  a distributed database. The lease elects a single writer to storage but never merges or reconciles
  data across hosts. Pointing several hosts at one prefix is only correct when they hold the **same**
  logical data (see [Distributed leasing](#distributed-leasing)); separate databases must use separate
  prefixes.
- Cloud backends beyond S3, VFS mirroring, and the IPC server are out of scope. Distributed leasing
  is implemented for the file and S3 backends (see above).
