/**
 * ReplicaClient interface and shared helpers for interacting with a replica
 * (an LTX destination). Mirrors litestream's `replica_client.go`.
 *
 * The interface is async/iterable oriented rather than Go's iterator/readcloser
 * model, but the semantics match:
 *  - ltxFiles returns LTX file metadata for a level, optionally seeking by TXID.
 *  - openLtxFile returns a byte stream for a range of an LTX file.
 *  - writeLtxFile writes an LTX file, preserving its creation timestamp.
 */

import nodePath from 'node:path';
import type { Readable } from 'node:stream';

import type { FileInfo, Header, PageIndex, TXID } from './ltx/index.ts';
import {
  decodePageData,
  decodePageIndex,
  formatFilename,
  HeaderSize,
  parseFilename,
  TrailerSize,
  type DecodedPage,
  unmarshalHeader,
} from './ltx/index.ts';
import { ByteReader } from './ltx/index.ts';
import { LTXFormatError, SqliteJsStreamError } from './errors.ts';
import { readU64BE } from './ltx/index.ts';
import { readAll } from './util/stream.ts';
import type { Logger } from './util/logger.ts';

/** Sentinel error to stop early iteration in FindLTXFiles. */
export const ErrStopIter = Symbol('stop iterator');

import { SnapshotLevel } from './ltx/constants.ts';

/** SnapshotLevel is the LTX level reserved for full snapshots. */
export { SnapshotLevel };

export interface ReplicaClient {
  /** Type returns the type of client (e.g. "file"). */
  type(): string;
  /** Init initializes the replica client connection (idempotent). */
  init(): Promise<void>;
  /**
   * ltxFiles returns all LTX files for a level. If seek is non-zero, only files
   * with MinTXID >= seek are returned. useMetadata controls timestamp accuracy.
   */
  ltxFiles(opts: LTXFilesOptions): AsyncIterable<FileInfo>;
  /**
   * Optional. Returns the highest TXID among the LTX files visible on the
   * replica, across all levels (0 when it has none). A backend implements it
   * when it can compute it more cheaply than a listing of each level, and
   * must guarantee that the files it counted were all visible under one
   * unchanged state of the replica. {@link Replica.calcPos} uses it when the
   * client has it, and lists each level with {@link ReplicaClient.ltxFiles}
   * otherwise. A backend which cannot establish that state, because it keeps
   * changing, fails with {@link ErrReplicaChanging}: the call can be retried.
   */
  maxTXID?(): Promise<TXID>;
  /**
   * Optional. Lists in one operation the LTX files of the levels `minLevel`
   * to `maxLevel` which end above `after` (`maxTXID > after`), in the order
   * of the levels. A backend implements it when it can list the levels more
   * cheaply than one by one with {@link ReplicaClient.ltxFiles}, and must
   * guarantee that the files it returns were all visible under one unchanged
   * state of the replica. It keeps in memory the files it returns and no
   * other: a caller passes the highest `after` it can. The restore plan of
   * the latest backup and {@link Replica.follow} use it when the client has
   * it. A backend which cannot establish that state, because it keeps
   * changing, fails with {@link ErrReplicaChanging} and returns no file: the
   * call can be retried.
   */
  ltxFilesAbove?(opts: LTXFilesAboveOptions): Promise<FileInfo[]>;
  /**
   * openLtxFile returns a reader over an LTX file range. If size is 0 the range
   * extends to the end of the file. Throws if the file does not exist.
   */
  openLtxFile(opts: OpenLTXFileOptions): Promise<Readable>;
  /**
   * Optional. Reads the same range as openLtxFile directly into memory.
   * Backends that already have the bytes can avoid creating a stream.
   */
  readLtxFile?(opts: OpenLTXFileOptions): Promise<Uint8Array>;
  /** writeLtxFile writes an LTX file to the replica and returns its metadata. */
  writeLtxFile(
    opts: WriteLTXFileOptions,
    body: AsyncIterable<Uint8Array | string>,
  ): Promise<FileInfo>;
  /** deleteLtxFiles deletes one or more LTX files. */
  deleteLtxFiles(infos: FileInfo[]): Promise<void>;
  /** deleteAll deletes all files on the replica. */
  deleteAll(): Promise<void>;
  /** setLogger sets the logger for the client. */
  setLogger(logger: Logger): void;
  /**
   * Optional fenced-write capability. Raises the stored replication generation
   * to `generation`, failing with {@link ErrGenerationSuperseded} if a higher
   * one is already registered, and fences the client on it. Once it resolves,
   * uploads and deletions of older generations fail with
   * {@link ErrGenerationSuperseded}, and none of their uploads that the
   * caller's next restore misses is ever read. Call it before restoring, then
   * write. Backends that support fencing implement this method (PostgreSQL,
   * S3).
   *
   * A backend which finds the position of the replica while it registers may
   * resolve with it: the TXID {@link ReplicaClient.maxTXID} or
   * {@link Replica.calcPos} would return when the call resolves, with the
   * same guarantee, so that the caller does not compute it again right
   * after. It is the position at that time only: what the writer of this
   * generation uploads later is not in it. A backend resolves with nothing
   * when it does not compute the position, or could not prove it (S3 during
   * a concurrent change of the generations): the caller then computes it.
   */
  registerGeneration?(generation: bigint): Promise<TXID | undefined | void>;
}

/** Options of {@link ReplicaClient.ltxFilesAbove}. */
export interface LTXFilesAboveOptions {
  /** Only the files with a `maxTXID` above this one are returned (0: all of them). */
  after: TXID;
  /** The lowest level listed. Defaults to 0. */
  minLevel?: number;
  /** The highest level listed. Defaults to the snapshot level. */
  maxLevel?: number;
  useMetadata: boolean;
}

export interface LTXFilesOptions {
  level: number;
  seek: TXID;
  useMetadata: boolean;
}

export interface OpenLTXFileOptions {
  level: number;
  minTXID: TXID;
  maxTXID: TXID;
  offset: number;
  size: number;
}

export interface WriteLTXFileOptions {
  level: number;
  minTXID: TXID;
  maxTXID: TXID;
}

/** LTXDir returns the path to an LTX directory (root/ltx). */
export function ltxDir(root: string): string {
  return nodePath.join(root, 'ltx');
}

/** LTXLevelDir returns the path to an LTX level directory. */
export function ltxLevelDir(root: string, level: number): string {
  return nodePath.join(ltxDir(root), String(level));
}

/** LTXFilePath returns the path to a single LTX file. */
export function ltxFilePath(
  root: string,
  level: number,
  minTXID: TXID,
  maxTXID: TXID,
): string {
  return nodePath.join(ltxLevelDir(root, level), formatFilename(minTXID, maxTXID));
}

/** LTXError wraps errors reading/writing a specific LTX file. */
export class LTXError extends SqliteJsStreamError {
  readonly op: string;
  readonly path: string;
  readonly level: number;
  readonly minTXID: TXID;
  readonly maxTXID: TXID;
  readonly cause: unknown;

  constructor(op: string, path: string, level: number, minTXID: TXID, maxTXID: TXID, err: unknown) {
    super('ERR_LTX', `${op} ltx file: ${err instanceof Error ? err.message : String(err)}`);
    this.name = 'LTXError';
    this.op = op;
    this.path = path;
    this.level = level;
    this.minTXID = minTXID;
    this.maxTXID = maxTXID;
    this.cause = err;
  }
}

const DEFAULT_ESTIMATED_PAGE_INDEX_SIZE = 32 * 1024;

/**
 * FindLTXFiles returns a list of LTX files on a level matching `filter`.
 * The filter may throw ErrStopIter to end iteration early.
 */
export async function findLtxFiles(
  _ctx: unknown,
  client: ReplicaClient,
  level: number,
  useMetadata: boolean,
  filter: (info: FileInfo) => boolean | Promise<boolean>,
): Promise<FileInfo[]> {
  const out: FileInfo[] = [];
  for await (const info of client.ltxFiles({ level, seek: 0n, useMetadata })) {
    const match = await filter(info);
    if (match) out.push(info);
  }
  return out;
}

/** Reads a whole range into memory. Use openLtxFile to stream large files. */
export async function readLtxBytes(client: ReplicaClient, opts: OpenLTXFileOptions): Promise<Uint8Array> {
  if (client.readLtxFile) return client.readLtxFile(opts);
  return readAll(await client.openLtxFile(opts));
}

/** FetchLTXHeader reads & returns the LTX header for the given file info. */
export async function fetchLtxHeader(client: ReplicaClient, info: FileInfo): Promise<Header> {
  const b = await readLtxBytes(client, {
    level: info.level,
    minTXID: info.minTXID,
    maxTXID: info.maxTXID,
    offset: 0,
    size: HeaderSize,
  });
  return unmarshalHeader(b);
}

/** FetchPageIndex decodes the page index from the tail of an LTX file. */
export async function fetchPageIndex(
  client: ReplicaClient,
  info: FileInfo,
): Promise<PageIndex> {
  const b = await fetchPageIndexData(client, info);
  const r = new ByteReader(b, 0);
  return decodePageIndex(r, info.level, info.minTXID, info.maxTXID);
}

/** Streaming fetchTail for the page index; sizes and reopens as needed. */
export async function fetchPageIndexData(client: ReplicaClient, info: FileInfo): Promise<Uint8Array> {
  let offset = info.size - DEFAULT_ESTIMATED_PAGE_INDEX_SIZE;
  if (offset < 0) offset = 0;

  const b = await readLtxBytes(client, {
    level: info.level,
    minTXID: info.minTXID,
    maxTXID: info.maxTXID,
    offset,
    size: 0,
  });

  if (b.length < TrailerSize + 8) {
    throw new LTXFormatError(`ltx file too short to contain a page index: ${b.length} bytes`);
  }

  const size = readU64BE(b, b.length - TrailerSize - 8);
  const relativeStart = b.length - Number(size) - TrailerSize - 8;
  if (relativeStart > 0) {
    return b.subarray(relativeStart);
  }

  // The read went to the end of the file, whose length it tells: `info.size` is less for a file stored compressed
  return readLtxBytes(client, {
    level: info.level,
    minTXID: info.minTXID,
    maxTXID: info.maxTXID,
    offset: offset + b.length - TrailerSize - 8 - Number(size),
    size: 0,
  });
}

/** FetchPage fetches and decodes a single page frame from an LTX file. */
export async function fetchPage(
  client: ReplicaClient,
  level: number,
  minTXID: TXID,
  maxTXID: TXID,
  offset: number,
  size: number,
): Promise<DecodedPage> {
  const b = await readLtxBytes(client, { level, minTXID, maxTXID, offset, size });
  return decodePageData(b);
}

// Re-exported for convenience in the file backend.
export { formatFilename, parseFilename };
