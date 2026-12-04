/**
 * Shared error base for sqlite-js-stream.
 *
 * Every typed library error extends {@link SqliteJsStreamError} and carries a
 * stable, Node-style `code` string (e.g. `ERR_NO_MATCHING_BACKUP`). This lets
 * callers catch any library error with a single `instanceof`, and branch on the
 * precise failure via `err.code` without matching message text.
 */
export class SqliteJsStreamError extends Error {
  /** Stable, machine-readable error code (Node.js convention). */
  readonly code: string;

  constructor(code: string, message: string) {
    super(message);
    this.name = 'SqliteJsStreamError';
    this.code = code;
  }
}

/** A required function argument is missing or invalid (`ERR_INVALID_ARGUMENT`). */
export class InvalidArgumentError extends SqliteJsStreamError {
  constructor(message: string) {
    super('ERR_INVALID_ARGUMENT', message);
    this.name = 'InvalidArgumentError';
  }
}

/** An incremental LTX file's page size differs from the base database. */
export class PageSizeMismatchError extends SqliteJsStreamError {
  constructor(message: string) {
    super('ERR_PAGE_SIZE_MISMATCH', message);
    this.name = 'PageSizeMismatchError';
  }
}

/** An LTX file is malformed/corrupt or violates the format (`ERR_LTX_FORMAT`). */
export class LTXFormatError extends SqliteJsStreamError {
  constructor(message: string) {
    super('ERR_LTX_FORMAT', message);
    this.name = 'LTXFormatError';
  }
}

/** A SQLite WAL file is malformed/corrupt (`ERR_WAL_FORMAT`). */
export class WALFormatError extends SqliteJsStreamError {
  constructor(message: string) {
    super('ERR_WAL_FORMAT', message);
    this.name = 'WALFormatError';
  }
}

/** A replica URL is malformed or uses an unsupported scheme (`ERR_REPLICA_URL`). */
export class ReplicaURLError extends SqliteJsStreamError {
  constructor(message: string) {
    super('ERR_REPLICA_URL', message);
    this.name = 'ReplicaURLError';
  }
}

/** A file/backend replica operation failed (`ERR_FILE_REPLICA`). */
export class FileReplicaError extends SqliteJsStreamError {
  constructor(message: string) {
    super('ERR_FILE_REPLICA', message);
    this.name = 'FileReplicaError';
  }
}

/** A SQLite database file is missing/invalid or could not be read (`ERR_DATABASE`). */
export class DatabaseError extends SqliteJsStreamError {
  constructor(message: string) {
    super('ERR_DATABASE', message);
    this.name = 'DatabaseError';
  }
}

/**
 * A fenced write was rejected because a newer replication generation is already
 * registered (`ERR_GENERATION_SUPERSEDED`). Raised by a backend that supports
 * generation fencing (the PostgreSQL and S3 clients) when an older writer
 * attempts to upload or delete files after a new writer has registered its
 * generation. A `Replica` that receives it stops writing.
 */
export class ErrGenerationSuperseded extends SqliteJsStreamError {
  /** The higher generation that superseded this writer. */
  readonly generation: bigint;

  constructor(generation: bigint) {
    super('ERR_GENERATION_SUPERSEDED', `write superseded by generation ${generation}`);
    this.name = 'ErrGenerationSuperseded';
    this.generation = generation;
  }
}

/**
 * The generations of the replica kept changing while its files were listed
 * (`ERR_REPLICA_CHANGING`): writers registered one after the other, and no
 * listing could tell which files are part of the replica. Nothing was
 * returned rather than files which a fence recorded meanwhile may hide.
 * Raised by a client which lists under one state of the replica (the S3
 * client: its position and its listing of all the levels). It is transient:
 * call again. {@link Replica.follow} does, at its next poll.
 */
export class ErrReplicaChanging extends SqliteJsStreamError {
  /** The listings which a change interrupted. */
  readonly attempts: number;

  constructor(attempts: number) {
    super('ERR_REPLICA_CHANGING', `the generations of the replica changed during each of ${attempts} listings; retry`);
    this.name = 'ErrReplicaChanging';
    this.attempts = attempts;
  }
}

/**
 * The replica is ahead of the local database (`ERR_REPLICA_AHEAD`): its latest
 * TXID is higher than the local one, so local changes would be numbered with
 * TXIDs the replica already has. Raised by `sync()` instead of silently not
 * uploading them, for example when a database was restored without recording
 * the restored position, or another writer used the same replica.
 */
export class ErrReplicaAhead extends SqliteJsStreamError {
  /** The local TXID. */
  readonly localTXID: bigint;
  /** The latest TXID of the replica. */
  readonly remoteTXID: bigint;

  constructor(localTXID: bigint, remoteTXID: bigint) {
    super('ERR_REPLICA_AHEAD', `replica is ahead of the local database: local TXID ${localTXID}, replica TXID ${remoteTXID}`);
    this.name = 'ErrReplicaAhead';
    this.localTXID = localTXID;
    this.remoteTXID = remoteTXID;
  }
}

/**
 * The paged VFS cannot be used (`ERR_PAGED_VFS_UNAVAILABLE`):
 * `@platformatic/sqlite-js-stream-paged-vfs` is not installed, has no native
 * library for this platform, or cannot load it (for example under the
 * permission model of Node.js, which forbids SQLite extensions). The cause is
 * in `cause`.
 */
export class ErrPagedVfsUnavailable extends SqliteJsStreamError {
  constructor(message: string, options?: { cause?: unknown }) {
    super('ERR_PAGED_VFS_UNAVAILABLE', message);
    this.name = 'ErrPagedVfsUnavailable';
    if (options && 'cause' in options) this.cause = options.cause;
  }
}

/**
 * The local database is incomplete (`ERR_INCOMPLETE_DATABASE`): a paged
 * restore of it did not finish, so some of its pages are missing from the
 * file. Raised by `sync()` and `snapshot()` instead of uploading them as
 * zeros. Restore the database again.
 */
export class ErrIncompleteDatabase extends SqliteJsStreamError {
  constructor(path: string) {
    super('ERR_INCOMPLETE_DATABASE', `the database ${path} is incomplete: a paged restore of it did not finish`);
    this.name = 'ErrIncompleteDatabase';
  }
}

/**
 * A paged restore was stopped before every page was filled
 * (`ERR_PAGED_RESTORE_CLOSED`), because its replica was closed or restored
 * again. The database stays incomplete until it is restored again.
 */
export class ErrPagedRestoreClosed extends SqliteJsStreamError {
  constructor(path: string) {
    super('ERR_PAGED_RESTORE_CLOSED', `the paged restore of ${path} was closed before the database was complete`);
    this.name = 'ErrPagedRestoreClosed';
  }
}
