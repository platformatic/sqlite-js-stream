/**
 * S3 replica client — replicates LTX files to an Amazon S3 bucket.
 *
 * Object layout mirrors the file backend:
 *   `{prefix}ltx/{level}/{minTXID}-{maxTXID}.ltx`
 *
 * The implementation talks to S3 through the AWS SDK v3 {@link S3Client}. A
 * minimal `send`-shaped client can be injected (e.g. an in-memory fake in
 * tests) so the upload strategy is testable without network access.
 *
 * Creation timestamps are preserved on upload as the `ltx-timestamp` object
 * metadata; listing falls back to the object's `LastModified`.
 *
 * The client also supports *fenced writes* (see {@link S3ReplicaClient.registerGeneration}).
 * S3 cannot check one object and write another in a single request, so fencing
 * is a protocol built from conditional writes:
 *
 * - `{prefix}/generation.json` holds the current generation and a list of
 *   *fences*. A fence `(generation, txid)` records the latest TXID of the
 *   replica right after `generation` was registered. Registering is a
 *   conditional write (`If-Match` / `If-None-Match: *`) that only raises the
 *   generation; the fence is then added with another conditional write.
 * - LTX files of a fenced client are written with `If-None-Match: *`, so a TXID
 *   range is written once per level, and carry their generation in the
 *   `ltx-generation` metadata. A file with no `ltx-generation` is generation 0.
 * - Listings ignore a file whose generation is lower than a fence's generation
 *   and whose `maxTXID` is above that fence's TXID: it was written by a
 *   superseded writer after the new one read the replica.
 * - After each upload, a fenced client re-reads the generation object and fails
 *   with {@link ErrGenerationSuperseded} if a higher generation is registered.
 *   An upload that resolves was therefore written while its generation was the
 *   latest, and every later generation sees it.
 */

import { Readable } from 'node:stream';
import { deflateSync, inflateSync } from 'node:zlib';

import {
  S3Client,
  AbortMultipartUploadCommand,
  CompleteMultipartUploadCommand,
  CreateMultipartUploadCommand,
  DeleteObjectsCommand,
  GetObjectCommand,
  HeadBucketCommand,
  HeadObjectCommand,
  ListObjectsV2Command,
  PutObjectCommand,
  UploadPartCommand,
} from '@aws-sdk/client-s3';

import {
  DefaultLeasePath,
  ErrGenerationSuperseded,
  ErrReplicaChanging,
  HeaderSize,
  InvalidArgumentError,
  LTXError,
  SnapshotLevel,
  formatFilename,
  noopLogger,
  parseFilename,
  unmarshalHeader,
  type FileInfo,
  type Logger,
  type LTXFilesAboveOptions,
  type LTXFilesOptions,
  type OpenLTXFileOptions,
  type ReplicaClient,
  type WriteLTXFileOptions,
} from '@platformatic/sqlite-js-stream';

import { LRUMapWithDelete } from 'mnemonist';

import { DirectRequests, type DirectRequestsOptions } from './direct.ts';
import { isConditionalConflict, isNotFound, isPreconditionFailed, readBody } from './util.ts';

/** The strategy identifier reported by {@link S3ReplicaClient.type}. */
export const ReplicaClientType = 's3';

/**
 * Minimal shape of a client used to send commands. The AWS SDK v3 `S3Client`
 * satisfies this; tests inject an in-memory fake instead of hitting the network.
 */
export interface S3ClientLike {
  send(command: any): Promise<any>;
}

/** A file of {@link S3ReplicaClient.writeLtxFiles}: where it goes, and its bytes. */
export interface S3WriteLtxFile {
  /** The client of the replica the file belongs to: its bucket, its prefix and its generation are used. */
  client: S3ReplicaClient;
  level: number;
  minTXID: bigint;
  maxTXID: bigint;
  /** The whole file. */
  body: Uint8Array;
}

/** The outcome of one file of {@link S3ReplicaClient.writeLtxFiles}. */
export type S3WriteLtxFileResult = { info: FileInfo; error?: undefined } | { info?: undefined; error: Error };

/** Options of {@link S3ReplicaClient.writeLtxFiles}. */
export interface S3WriteLtxFilesOptions {
  /** How many replicas are written at the same time. Defaults to 16. */
  concurrency?: number;
}

/** How the level-0 files are uploaded as small objects, see {@link S3ReplicaClientOptions.smallUploads}. */
export interface SmallUploadsOptions {
  /**
   * The size, in bytes, up to which the store answers an upload sooner: the
   * body of the object plus the names and the values of its metadata.
   * Defaults to {@link SMALL_OBJECT_LIMIT}, and is at most
   * {@link MAX_SMALL_OBJECT_LIMIT}.
   */
  limit?: number;
  /**
   * The largest file, in bytes, which is compressed to see whether it fits
   * in `limit`. The compression is synchronous, and is wasted on a file
   * which does not fit: about 40 microseconds for 4 KiB which do not
   * compress, and 1 ms for 64 KiB. Defaults to
   * {@link SMALL_UPLOAD_MAX_FILE_SIZE}.
   */
  maxFileSize?: number;
}

/** Configuration for {@link S3ReplicaClient}. */
export interface S3ReplicaClientOptions {
  /** S3 bucket name. Required. */
  bucket: string;
  /** Object key prefix (e.g. `backup`). Trailing slash is added as needed. */
  prefix?: string;
  /** AWS region. Defaults to the AWS SDK region resolution chain. */
  region?: string;
  /** Custom endpoint URL (e.g. for MinIO / LocalStack). */
  endpoint?: string;
  accessKeyId?: string;
  secretAccessKey?: string;
  sessionToken?: string;
  /** Inject a preconfigured client. Mostly for tests. */
  client?: S3ClientLike;
  /**
   * Whether the two requests of an acknowledged write, the upload of a small
   * LTX file and the read of the generation object, are sent without the
   * request stack of the AWS SDK, which costs more CPU than the rest of a
   * small write. The client, when it is an AWS SDK v3 one, still gives the
   * endpoint, the region and the credentials, and gets every request which is
   * not answered as expected: it retries and reports errors as before. The
   * upload is signed with the SHA-256 of the file, which the store checks, in
   * place of the SDK's CRC32 checksum. Defaults to true.
   *
   * An object in place of `true` says how they are sent: the undici
   * `dispatcher`, in place of the shared one of 50 connections to a store,
   * and the `pause` in milliseconds after a request the SDK had to send
   * again (30,000).
   */
  directRequests?: boolean | DirectRequestsOptions;
  /**
   * Whether a fenced client names the level-0 files it writes after its
   * generation: `{minTXID}-{maxTXID}.g{generation}.ltx`. Two writers of
   * different generations then never write the same key, so the upload needs
   * no `If-None-Match`, a condition S3 takes longer to answer than a plain
   * write, and a listing knows the generation of such a file from its name,
   * without a HeadObject. The files of the other levels keep their names and
   * their conditional writes. Defaults to true.
   *
   * Every client reads both names, whatever the option. A version before
   * this one does not: it skips these files and takes the replica for a
   * shorter one. `false` keeps the plain names, for a bucket such a version
   * still reads or writes.
   */
  generationInKey?: boolean;
  /**
   * The most level-0 files whose key is remembered, the least recently used
   * one being forgotten first. Reading a file a client listed or wrote then
   * needs no request to find its key, where a file which is not remembered
   * costs a listing of its TXID range.
   *
   * The cache belongs to the process, not to the replica client: the replica
   * clients of the same size share its room, each with its own entries, so
   * that a process with thousands of replicas keeps one bounded cache and not
   * one for each. Defaults to 10,000, about 1 MB when full.
   */
  fileKeyCacheSize?: number;
  /**
   * Whether the level-0 files are uploaded in their smallest form, which S3
   * answers sooner: without metadata when the name has the generation, and
   * compressed when that makes the object a small one. Defaults to true.
   *
   * Every client reads both forms, whatever the option. `false` is for a
   * bucket which an older version or another program reads.
   */
  smallUploads?: boolean | SmallUploadsOptions;
  /**
   * Fenced-write generation, or `null` (the default) to disable fencing. Set
   * by {@link S3ReplicaClient.registerGeneration}; when set, uploads and
   * deletions fail with {@link ErrGenerationSuperseded} once a higher
   * generation is registered.
   */
  generation?: bigint | null;
}

/** Configuration for {@link S3ReplicaClient.deletePrefix}. */
export interface S3DeletePrefixOptions {
  /** S3 bucket name. Required. */
  bucket: string;
  /**
   * Prefix to delete: the replica at this prefix and every replica under
   * `prefix/` (`a` covers `a` and `a/b`, not `ab`). Leading/trailing slashes
   * are normalized away. Must not be empty.
   */
  prefix: string;
  /** AWS region. Defaults to the AWS SDK region resolution chain. */
  region?: string;
  /** Custom endpoint URL (e.g. for MinIO / LocalStack). */
  endpoint?: string;
  accessKeyId?: string;
  secretAccessKey?: string;
  sessionToken?: string;
  /** Inject a preconfigured client. */
  client?: S3ClientLike;
  /**
   * Fences the deletion: it fails with {@link ErrGenerationSuperseded} if a
   * replica under the prefix has a higher generation, checked before deleting
   * any of its objects (best effort, see {@link S3ReplicaClient.deletePrefix}).
   * `null` (the default) deletes unconditionally.
   */
  generation?: bigint | null;
}

/** Name of the generation object, relative to the replica prefix. */
export const GenerationObjectName = 'generation.json';

/** Object metadata key carrying the generation of a fenced LTX upload. */
export const GenerationMetadataKey = 'ltx-generation';

/**
 * A fence: `generation` was registered when the latest TXID of the replica was
 * `txid`. Files of lower generations with a `maxTXID` above `txid` are ignored.
 */
export interface GenerationFence {
  generation: bigint;
  txid: bigint;
}

/** Contents of the generation object. */
export interface GenerationState {
  /** The highest registered generation. */
  generation: bigint;
  /** Fences, in registration order (one per generation that completed registration). */
  fences: GenerationFence[];
}

/**
 * Returns true if a file of `generation` ending at `maxTXID` is part of the
 * replica: no fence of a higher generation was recorded below `maxTXID`.
 */
export function isFenced(fences: readonly GenerationFence[], generation: bigint, maxTXID: bigint): boolean {
  for (const f of fences) {
    if (f.generation > generation && maxTXID > f.txid) return false;
  }
  return true;
}

/** Matches the key of an LTX file, capturing the prefix of its replica. */
const LTX_KEY_RE = /^(.+)\/ltx\/\d+\/[^/]+$/;

/** Returns the prefix of the replica a key belongs to, or null if none. */
function replicaOfKey(key: string): string | null {
  for (const name of [GenerationObjectName, DefaultLeasePath]) {
    if (key.endsWith(`/${name}`)) return key.slice(0, -(name.length + 1));
  }
  return LTX_KEY_RE.exec(key)?.[1] ?? null;
}

/** Builds an S3 client from connection options, unless one is injected. */
function createClient(opts: {
  client?: S3ClientLike;
  region?: string;
  endpoint?: string;
  accessKeyId?: string;
  secretAccessKey?: string;
  sessionToken?: string;
}): S3ClientLike {
  return (
    opts.client ??
    new S3Client({
      region: opts.region,
      endpoint: opts.endpoint,
      credentials: opts.accessKeyId
        ? {
            accessKeyId: opts.accessKeyId,
            secretAccessKey: opts.secretAccessKey ?? '',
            sessionToken: opts.sessionToken,
          }
        : undefined,
    })
  );
}

/**
 * The size up to which S3 answers an upload about 6 ms sooner: body plus
 * metadata names and values. Not documented: measured in us-east-1 in
 * December 2026, see {@link SmallUploadsOptions.limit}.
 */
export const SMALL_OBJECT_LIMIT = 172;

/**
 * The largest {@link SmallUploadsOptions.limit}. A reader does not know the
 * limit of the writer: it takes any level-0 object up to this size for one
 * which may be compressed, and reads it whole.
 *
 * It is a constant and not an option on purpose: every client of a bucket
 * must agree on it. A reader with a smaller value than a writer would take a
 * compressed file for a plain one.
 */
export const MAX_SMALL_OBJECT_LIMIT = 4096;

/** The default {@link SmallUploadsOptions.maxFileSize}: a page of SQLite, which holds the small writes. */
export const SMALL_UPLOAD_MAX_FILE_SIZE = 4096;

/** The length of the header of a zlib stream. It tells a compressed file from an LTX file, which starts with `LTX1`. */
const ZLIB_HEADER_SIZE = 2;

/** The compressed form of an LTX file: a zlib stream, whose header and checksum take 6 bytes. */
function compressFile(bytes: Uint8Array): Uint8Array {
  return deflateSync(bytes, { level: 9 });
}

/** Whether the bytes of an object start as a zlib stream does: deflate, a window of 32 KiB, and a valid check. */
function isCompressed(bytes: Uint8Array): boolean {
  return bytes.length >= ZLIB_HEADER_SIZE && bytes[0] === 0x78 && ((bytes[0] << 8) | bytes[1]) % 31 === 0;
}

/** The LTX file of a level-0 object, which holds it as it is or compressed. */
function expandFile(bytes: Uint8Array): Uint8Array {
  return isCompressed(bytes) ? inflateSync(bytes) : bytes;
}

/** The same bytes as a `Buffer`, which the readers of a file expect, without a copy. */
function asBuffer(bytes: Uint8Array): Buffer {
  return Buffer.isBuffer(bytes) ? bytes : Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength);
}

/**
 * The body of an object whose size the store did not tell, read a part at a
 * time: enough of it to tell what the object is, then the rest as a stream,
 * so that a large one is never held in memory.
 */
class BodyReader {
  private readonly body: unknown;
  private readonly logger: Logger;
  private readonly chunks: AsyncIterator<Uint8Array>;
  private held: Uint8Array[] = [];
  private length = 0;
  /** Whether the body was read to its end. */
  ended = false;

  constructor(body: unknown, logger: Logger) {
    this.body = body;
    this.logger = logger;
    const source = body instanceof Uint8Array ? Readable.from([body]) : (body as AsyncIterable<Uint8Array>);
    this.chunks = source[Symbol.asyncIterator]();
  }

  /**
   * Reads until `wanted` bytes are held or the body ends, and returns what
   * is held: `wanted` bytes or more, as the chunks come, unless the body
   * ended before.
   */
  async upTo(wanted: number): Promise<Buffer> {
    while (this.length < wanted && !this.ended) {
      const next = await this.chunks.next();
      if (next.done) this.ended = true;
      else {
        this.held.push(next.value);
        this.length += next.value.length;
      }
    }
    return this.held.length === 1 ? asBuffer(this.held[0]) : Buffer.concat(this.held);
  }

  /** What is held, then what is left of the body, read as its reader asks for it. */
  rest(): Readable {
    let head: Uint8Array | null = this.length > 0 ? Buffer.concat(this.held) : null;
    this.held = [];
    let pulling = false;
    const pull = async (stream: Readable): Promise<void> => {
      try {
        while (!this.ended && !stream.destroyed) {
          const next = await this.chunks.next();
          if (stream.destroyed) return;
          if (next.done) this.ended = true;
          else if (!stream.push(next.value)) return;
        }
        if (this.ended) stream.push(null);
      } catch (err) {
        stream.destroy(err as Error);
      } finally {
        pulling = false;
      }
    };
    return new Readable({
      read() {
        if (head !== null) {
          const first = head;
          head = null;
          if (!this.push(first)) return;
        }
        if (pulling) return;
        pulling = true;
        void pull(this);
      },
      // The body is closed when the destruction starts, not when it is done: the stream may be waiting for a chunk
      // which never comes, or may never have been read. Its connection is free again.
      destroy: (err, callback) => {
        this.close();
        callback(err);
      },
    });
  }

  /** Closes the body, whose connection is then free: what is left of it is not read. */
  close(): void {
    const source = this.body as { destroy?: () => void };
    if (typeof source.destroy === 'function') source.destroy();
    else {
      this.chunks.return?.().catch((err: unknown) => this.logger.debug('cannot close the body of an object', { err }));
    }
  }
}

/**
 * The file of a level-0 object whose size the store did not tell. No more of
 * it is read than a small object has: a longer one is not compressed, and is
 * passed on as it comes, without being held in memory.
 */
async function expandUnsized(body: unknown, logger: Logger): Promise<Readable | Uint8Array> {
  const reader = new BodyReader(body, logger);
  const head = await reader.upTo(MAX_SMALL_OBJECT_LIMIT + 1);
  if (head.length <= MAX_SMALL_OBJECT_LIMIT) return expandFile(head);
  return reader.ended ? head : reader.rest();
}

/** A zero size reads to the end of the expanded file. */
function filePart(file: Uint8Array, offset: number, size: number): Uint8Array {
  return file.subarray(offset, size > 0 ? offset + size : file.length);
}

/** The bytes the metadata of an object takes of {@link SmallUploadsOptions.limit}. */
function metadataSize(metadata: Record<string, string>): number {
  let size = 0;
  for (const [name, value] of Object.entries(metadata)) size += name.length + value.length;
  return size;
}

/** The total size of the object a ranged read answered a part of, from its `Content-Range`, or null. */
function totalSize(contentRange: string | undefined): number | null {
  const total = /\/(\d+)$/.exec(contentRange ?? '')?.[1];
  return total === undefined ? null : Number(total);
}

/** Retries of a conditional write that keeps conflicting with concurrent ones. */
const MAX_CONDITIONAL_ATTEMPTS = 10;

/** HeadObject requests in flight while resolving the generation of listed files. */
const HEAD_CONCURRENCY = 16;

/** Cached generations of listed objects (by key and ETag). */
const GENERATION_CACHE_SIZE = 10_000;

/** Parses the `ltx-generation` metadata (0 when absent or invalid). */
function metadataGeneration(metadata: Record<string, string> | undefined): bigint {
  const v = metadata?.[GenerationMetadataKey];
  if (v === undefined || !/^\d+$/.test(v)) return 0n;
  return BigInt(v);
}

/** Serializes a generation state (bigints as decimal strings). */
function encodeGenerationState(state: GenerationState): Uint8Array {
  return new TextEncoder().encode(
    JSON.stringify({
      generation: state.generation.toString(),
      fences: state.fences.map((f) => ({ generation: f.generation.toString(), txid: f.txid.toString() })),
    }),
  );
}

/** Parses a generation object body. */
function decodeGenerationState(data: Uint8Array): GenerationState {
  const parsed = JSON.parse(new TextDecoder().decode(data)) as {
    generation?: string;
    fences?: Array<{ generation?: string; txid?: string }>;
  };
  return {
    generation: BigInt(parsed.generation ?? '0'),
    fences: (parsed.fences ?? []).map((f) => ({
      generation: BigInt(f.generation ?? '0'),
      txid: BigInt(f.txid ?? '0'),
    })),
  };
}

/**
 * Scans of the levels which a change of the generation object may interrupt
 * before the scan fails with {@link ErrReplicaChanging}. A registration
 * writes the object twice, so two of them back to back interrupt four scans.
 */
const SCAN_ATTEMPTS = 5;

/**
 * Whether two reads of the generation object returned the same object: by
 * ETag, or by content when the store returned none.
 */
function sameGenerationObject(
  a: { state: GenerationState; etag: string } | null,
  b: { state: GenerationState; etag: string } | null,
): boolean {
  if (a === null || b === null) return a === b;
  if (a.etag !== '' && b.etag !== '') return a.etag === b.etag;
  if (a.state.generation !== b.state.generation || a.state.fences.length !== b.state.fences.length) return false;
  for (let i = 0; i < a.state.fences.length; i++) {
    const x = a.state.fences[i];
    const y = b.state.fences[i];
    if (x.generation !== y.generation || x.txid !== y.txid) return false;
  }
  return true;
}

/** The name of a level-0 file written under a generation, see {@link S3ReplicaClientOptions.generationInKey}. */
const GENERATION_NAME_RE = /^([0-9a-f]{16}-[0-9a-f]{16})\.g([0-9a-f]{16})\.ltx$/;

/** The most level-0 files whose key is remembered, see {@link S3ReplicaClientOptions.fileKeyCacheSize}. */
const DEFAULT_FILE_KEY_CACHE_SIZE = 10_000;

/** What is remembered of a level-0 file. */
interface RememberedFile {
  /** The generation in the name of the file, `null` for a name without one. */
  generation: bigint | null;
  /** Whether its object is at most {@link MAX_SMALL_OBJECT_LIMIT} bytes, and so may hold the file compressed. */
  small: boolean;
}

/** The level-0 files which are remembered, by replica client and file name. */
type FileKeyCache = LRUMapWithDelete<string, RememberedFile>;

/**
 * The caches, by their size: the replica clients of a process which ask for
 * the same size share one. A cache is made when a replica client first
 * remembers a file, as it is allocated whole.
 */
const fileKeyCaches = new Map<number, FileKeyCache>();

/** Tells the entries of a replica client from those of the others in a shared cache. */
let nextCacheId = 0;

/** Returns `{minTXID}-{maxTXID}.g{generation}.ltx`. */
function formatGenerationName(minTXID: bigint, maxTXID: bigint, generation: bigint): string {
  return `${formatFilename(minTXID, maxTXID).slice(0, -4)}.g${generation.toString(16).padStart(16, '0')}.ltx`;
}

/**
 * Parses the name of an LTX object of `level`: `generation` is the one in the
 * name of a level-0 file written under it, `null` for a file whose generation
 * is in its metadata. Throws for a name which is not one of an LTX file.
 */
function parseObjectName(level: number, name: string): { minTXID: bigint; maxTXID: bigint; generation: bigint | null } {
  const m = level === 0 ? GENERATION_NAME_RE.exec(name) : null;
  if (m === null) return { ...parseFilename(name), generation: null };
  return { ...parseFilename(`${m[1]}.ltx`), generation: BigInt(`0x${m[2]}`) };
}

/** A file of a listing, with what tells its generation: its name, or its key and its ETag. */
interface ListedFile {
  /** The generation in the name of the file, `null` when it is in its metadata. */
  generation: bigint | null;
  info: FileInfo;
  key: string;
  etag: string | undefined;
}

/** The lowest TXID of `fences`, or null without fences: no fence hides a file ending at or below it. */
function lowestFenceTXID(fences: readonly GenerationFence[]): bigint | null {
  let lowest: bigint | null = null;
  for (const f of fences) {
    if (lowest === null || f.txid < lowest) lowest = f.txid;
  }
  return lowest;
}

/** Runs `fn` over `items` with at most `limit` calls in flight, preserving order. */
async function mapLimit<T, R>(items: readonly T[], limit: number, fn: (item: T) => Promise<R>): Promise<R[]> {
  const out = new Array<R>(items.length);
  let next = 0;
  const worker = async (): Promise<void> => {
    while (next < items.length) {
      const i = next++;
      out[i] = await fn(items[i]);
    }
  };
  await Promise.all(Array.from({ length: Math.min(limit, items.length) }, worker));
  return out;
}

/** Conditional headers of a write. */
type WriteCondition = { IfNoneMatch: '*' } | { IfMatch: string } | Record<string, never>;

/** Normalized base prefix (no leading/trailing slash, `''` when empty). */
function normalizePrefix(prefix: string): string {
  return prefix.replace(/^\/+/, '').replace(/\/+$/, '');
}

/** Concatenate byte chunks into a single Uint8Array. */
function concatBytes(chunks: readonly Uint8Array[]): Uint8Array {
  let total = 0;
  for (const c of chunks) total += c.length;
  const out = new Uint8Array(total);
  let o = 0;
  for (const c of chunks) {
    out.set(c, o);
    o += c.length;
  }
  return out;
}

/** S3 requires every multipart part (except the last) to be at least 5 MiB. */
const MULTIPART_MIN_PART_SIZE = 5 * 1024 * 1024;

/** S3ReplicaClient writes LTX files to an Amazon S3 bucket. */
export class S3ReplicaClient implements ReplicaClient {
  readonly bucket: string;
  readonly prefix: string;
  private client: S3ClientLike;
  /** The requests of a write which do not go through the SDK, if any. */
  private direct: DirectRequests | null;
  private logger: Logger = noopLogger;
  private generation: bigint | null;
  /** The higher generation that superseded this client, once observed. */
  private supersededBy: bigint | null = null;
  /** Generation of listed objects, keyed by `key` + ETag (objects are immutable). */
  private readonly objectGenerations = new Map<string, bigint>();
  /** Whether the level-0 files of a fenced write are named after its generation. */
  private generationInKey: boolean;
  /** Whether the level-0 files are uploaded in their smallest form. */
  private readonly smallUploads: boolean;
  /** The size up to which an object is a small one for the store. */
  private readonly smallObjectLimit: number;
  /** The largest file which is compressed to see whether it fits. */
  private readonly smallUploadMaxFileSize: number;
  /**
   * Where the level-0 files this client listed or wrote are: the generation
   * in the name of each, `null` for a name without one. A range has one
   * visible file, but a superseded writer may have left another one under
   * its own generation, and the range alone does not tell which is which.
   */
  private get fileGenerations(): FileKeyCache | undefined {
    return fileKeyCaches.get(this.fileKeyCacheSize);
  }
  /**
   * The entry of a level-0 file in {@link fileGenerations}. The cache is
   * shared, its entries are not: what a replica client remembers is what it
   * listed or wrote itself, and a writer which was superseded remembers files
   * which are not part of the replica.
   */
  private cacheKey(minTXID: bigint, maxTXID: bigint): string {
    return `${this.cacheId}/${formatFilename(minTXID, maxTXID)}`;
  }
  private readonly cacheId = nextCacheId++;
  private readonly fileKeyCacheSize: number;
  /** Whether the bucket check of {@link init} succeeded. */
  private bucketChecked = false;
  /** The bucket check in flight, shared by the calls which overlap it. */
  private bucketCheck: Promise<void> | null = null;

  constructor(opts: S3ReplicaClientOptions) {
    if (!opts.bucket) {
      throw new Error('S3 replica client: bucket is required');
    }
    this.bucket = opts.bucket;
    this.prefix = normalizePrefix(opts.prefix ?? '');
    this.generation = opts.generation ?? null;
    this.client = createClient(opts);
    this.direct =
      opts.directRequests === false
        ? null
        : DirectRequests.for(this.client, opts.directRequests === true ? {} : opts.directRequests);
    this.generationInKey = opts.generationInKey ?? true;
    const fileKeyCacheSize = opts.fileKeyCacheSize ?? DEFAULT_FILE_KEY_CACHE_SIZE;
    if (!Number.isSafeInteger(fileKeyCacheSize) || fileKeyCacheSize < 1) {
      throw new RangeError(`fileKeyCacheSize must be a positive integer, got ${fileKeyCacheSize}`);
    }
    this.fileKeyCacheSize = fileKeyCacheSize;
    this.smallUploads = opts.smallUploads !== false;
    const small = typeof opts.smallUploads === 'object' ? opts.smallUploads : {};
    const limit = small.limit ?? SMALL_OBJECT_LIMIT;
    if (!Number.isSafeInteger(limit) || limit < 1 || limit > MAX_SMALL_OBJECT_LIMIT) {
      throw new RangeError(`smallUploads.limit must be an integer from 1 to ${MAX_SMALL_OBJECT_LIMIT}, got ${limit}`);
    }
    this.smallObjectLimit = limit;
    const maxFileSize = small.maxFileSize ?? SMALL_UPLOAD_MAX_FILE_SIZE;
    if (!Number.isSafeInteger(maxFileSize) || maxFileSize < 1) {
      throw new RangeError(`smallUploads.maxFileSize must be a positive integer, got ${maxFileSize}`);
    }
    this.smallUploadMaxFileSize = maxFileSize;
  }

  type(): string {
    return ReplicaClientType;
  }

  /**
   * Best-effort connectivity check; real I/O errors surface on first use. The
   * bucket is checked once per client: calls which overlap share one check,
   * and a check that failed is not remembered, so the next call checks again.
   */
  async init(): Promise<void> {
    if (this.bucketChecked) return;
    this.bucketCheck ??= this.checkBucket().finally(() => {
      this.bucketCheck = null;
    });
    await this.bucketCheck;
  }

  private async checkBucket(): Promise<void> {
    try {
      await this.client.send(new HeadBucketCommand({ Bucket: this.bucket }));
      this.bucketChecked = true;
    } catch (err) {
      this.logger.debug('s3 head bucket failed', err);
    }
  }

  setLogger(logger: Logger): void {
    this.logger = logger;
  }

  /** Returns the object key prefix (empty string if none). */
  prefixKey(): string {
    return this.prefix;
  }

  /** Returns `{prefix}ltx/{level}/`. */
  private levelPrefix(level: number): string {
    return `${this.prefix ? `${this.prefix}/` : ''}ltx/${level}/`;
  }

  /** Returns the object key for a level and TXID range. */
  private fileKey(level: number, minTXID: bigint, maxTXID: bigint): string {
    return `${this.levelPrefix(level)}${formatFilename(minTXID, maxTXID)}`;
  }

  /** Returns the key of a level-0 file written under `generation`. */
  private generationFileKey(minTXID: bigint, maxTXID: bigint, generation: bigint): string {
    return `${this.levelPrefix(0)}${formatGenerationName(minTXID, maxTXID, generation)}`;
  }

  /** Remembers where a level-0 file which is part of the replica is. */
  private rememberFile(minTXID: bigint, maxTXID: bigint, generation: bigint | null, size: number): void {
    let cache = this.fileGenerations;
    if (cache === undefined) {
      cache = new LRUMapWithDelete(this.fileKeyCacheSize);
      fileKeyCaches.set(this.fileKeyCacheSize, cache);
    }
    cache.set(this.cacheKey(minTXID, maxTXID), { generation, small: size <= MAX_SMALL_OBJECT_LIMIT });
  }

  /**
   * Returns the key of the file of a level and TXID range which is part of
   * the replica. Only a level-0 file needs a look: the one this client listed
   * or wrote is remembered, and for another one the keys of the range are
   * listed, which costs a request. When a superseded writer left a file of
   * the same range, the fences tell which one is hidden.
   */
  private async resolveKey(level: number, minTXID: bigint, maxTXID: bigint): Promise<string> {
    const plain = this.fileKey(level, minTXID, maxTXID);
    if (level !== 0) return plain;
    const name = formatFilename(minTXID, maxTXID);
    const known = this.fileGenerations?.get(this.cacheKey(minTXID, maxTXID));
    if (known !== undefined) {
      return known.generation === null ? plain : this.generationFileKey(minTXID, maxTXID, known.generation);
    }

    const prefix = this.levelPrefix(0);
    const res = await this.client.send(
      new ListObjectsV2Command({ Bucket: this.bucket, Prefix: `${prefix}${name.slice(0, -3)}` }),
    );
    const candidates: ListedFile[] = [];
    for (const obj of (res.Contents ?? []) as Array<{ Key?: string; ETag?: string; Size?: number; LastModified?: Date }>) {
      if (!obj.Key) continue;
      let generation: bigint | null;
      try {
        ({ generation } = parseObjectName(0, obj.Key.slice(prefix.length)));
      } catch (err) {
        this.logger.debug('skipping a key which is not an ltx file', { key: obj.Key, err });
        continue;
      }
      candidates.push({
        key: obj.Key,
        etag: obj.ETag,
        generation,
        info: { level, minTXID, maxTXID, size: obj.Size ?? 0, createdAt: (obj.LastModified ?? new Date(0)).getTime() },
      });
    }
    // No file: the caller is told so by the store, under the plain name.
    if (candidates.length === 0) return plain;
    let chosen = candidates[0];
    if (candidates.length > 1) {
      const fences = (await this.readGenerationObject())?.state.fences ?? [];
      const lowestFence = lowestFenceTXID(fences);
      let best: bigint | null = null;
      for (const candidate of candidates) {
        // Read from the store, never from the cache: see `isVisible`.
        const generation = candidate.generation ?? (await this.objectGeneration(candidate.key, candidate.etag));
        if (generation === null) continue; // deleted meanwhile
        if (lowestFence !== null && maxTXID > lowestFence && !isFenced(fences, generation, maxTXID)) continue;
        if (best === null || generation > best) {
          best = generation;
          chosen = candidate;
        }
      }
    }
    this.rememberFile(minTXID, maxTXID, chosen.generation, chosen.info.size);
    return chosen.key;
  }

  /** Returns the key of the generation object. */
  private generationKey(): string {
    return `${this.prefix ? `${this.prefix}/` : ''}${GenerationObjectName}`;
  }

  /** Current fenced-write generation, or `null` when fencing is disabled. */
  getGeneration(): bigint | null {
    return this.generation;
  }

  /** Reads the generation object, or returns `null` if fencing was never used. */
  async getGenerationState(): Promise<GenerationState | null> {
    return (await this.readGenerationObject())?.state ?? null;
  }

  private async readGenerationObject(): Promise<{ state: GenerationState; etag: string } | null> {
    let res;
    try {
      res =
        (await this.direct?.get(this.bucket, this.generationKey(), this.logger)) ??
        (await this.client.send(new GetObjectCommand({ Bucket: this.bucket, Key: this.generationKey() })));
    } catch (err) {
      if (isNotFound(err)) return null;
      throw err;
    }
    const state = decodeGenerationState(await readBody(res.Body));
    return { state, etag: String(res.ETag ?? '') };
  }

  /**
   * Writes the generation object if it was not changed since it was read with
   * `etag` (`null`: if it does not exist). Returns false on a lost race.
   */
  private async writeGenerationObject(state: GenerationState, etag: string | null): Promise<boolean> {
    try {
      await this.client.send(
        new PutObjectCommand({
          Bucket: this.bucket,
          Key: this.generationKey(),
          Body: encodeGenerationState(state),
          ContentType: 'application/json',
          ...(etag === null ? { IfNoneMatch: '*' } : { IfMatch: etag }),
        }),
      );
      return true;
    } catch (err) {
      if (isPreconditionFailed(err) || isConditionalConflict(err)) return false;
      throw err;
    }
  }

  /** Records that this client was superseded by `generation` and returns the error. */
  private superseded(generation: bigint): ErrGenerationSuperseded {
    this.supersededBy = generation;
    return new ErrGenerationSuperseded(generation);
  }

  /**
   * Fails with {@link ErrGenerationSuperseded} if a generation higher than this
   * client's is registered. A no-op when fencing is disabled.
   */
  private assertGeneration(): Promise<void> {
    return this.assertGenerationOf(this.generation);
  }

  /**
   * Fails with {@link ErrGenerationSuperseded} if a generation higher than
   * `generation` is registered: the one a file was written under, which stays
   * the same from the moment the file was handed over to its acknowledgement.
   * The client may register another generation meanwhile, also while this
   * reads the replica, and that one tells nothing of the file.
   */
  private async assertGenerationOf(generation: bigint | null): Promise<void> {
    if (generation === null) return;
    if (this.generation === generation && this.supersededBy !== null) {
      throw new ErrGenerationSuperseded(this.supersededBy);
    }
    const cur = await this.readGenerationObject();
    if (cur !== null && cur.state.generation > generation) {
      // Only a client which is still under that generation is superseded from now on.
      if (this.generation === generation) throw this.superseded(cur.state.generation);
      throw new ErrGenerationSuperseded(cur.state.generation);
    }
  }

  /**
   * Raises the replica's generation to `generation`, failing with
   * {@link ErrGenerationSuperseded} if a higher one is already registered, and
   * records a fence at the replica's latest TXID as read after the
   * registration. From then on, files of lower generations above that TXID
   * are ignored by every listing, and uploads and deletions of lower
   * generations fail once they observe the new generation.
   *
   * Call it before restoring: the restore then sees every file that a former
   * writer can still make part of the replica. Registering the current
   * generation again is a no-op that keeps its fence.
   *
   * Resolves with the position of the replica, the TXID {@link maxTXID}
   * returns, when the scan of this call proves it, so that the caller does
   * not scan the levels again right after:
   *  - a first registration returns the TXID of the fence it recorded. The
   *    files of lower generations which end above it are hidden from then on,
   *    and this generation has written nothing yet;
   *  - registering again a generation which has its fence returns the TXID
   *    of the scan, when the generation object was the same before and after
   *    it, which is what {@link maxTXID} guarantees. This generation may have
   *    written files since its first registration: they are counted.
   * It resolves with `undefined` otherwise (the generation object changed
   * during the scan, or another registration of the same generation recorded
   * the fence): the caller then asks {@link maxTXID}. In both cases the TXID
   * is the position at the time of the call, as one of {@link maxTXID} is:
   * what the writer of this generation uploads afterwards is not in it.
   */
  async registerGeneration(generation: bigint): Promise<bigint | undefined> {
    // 1. Raise the generation (compare-and-swap on the generation object).
    for (let attempt = 0; ; attempt++) {
      if (attempt >= MAX_CONDITIONAL_ATTEMPTS) {
        throw new Error('S3 replica client: too many conflicts registering the generation');
      }
      const cur = await this.readGenerationObject();
      if (cur !== null && cur.state.generation > generation) {
        throw new ErrGenerationSuperseded(cur.state.generation);
      }
      if (cur !== null && cur.state.generation === generation) break;
      const next = { generation, fences: cur?.state.fences ?? [] };
      if (await this.writeGenerationObject(next, cur?.etag ?? null)) break;
    }
    this.generation = generation;
    this.supersededBy = null;

    // 2. Read the latest TXID of the replica. Files of lower generations that
    //    land from now on and end above it are not part of the replica.
    //    The fences are read once for the scan, after the registration: step 3
    //    looks at the generation object again before it records the fence.
    //    The generation of the files it looks at is read from the store, not
    //    from the cache of this client: see `isVisible`.
    const scanned = await this.readGenerationObject();
    const txid = await this.maxVisibleTXID(scanned?.state.fences ?? []);

    // 3. Record the fence, unless a higher generation registered meanwhile.
    //    The TXID is the position of the replica only if the generation
    //    object did not change during the scan: the first look of this step
    //    tells it, and a write which then succeeds is conditional on it.
    let position: bigint | undefined;
    for (let attempt = 0; ; attempt++) {
      if (attempt >= MAX_CONDITIONAL_ATTEMPTS) {
        throw new Error('S3 replica client: too many conflicts recording the generation fence');
      }
      const cur = await this.readGenerationObject();
      const stored = cur?.state.generation ?? generation;
      if (stored > generation) throw this.superseded(stored);
      const unchanged = attempt === 0 && sameGenerationObject(scanned, cur);
      const fences = cur?.state.fences ?? [];
      let fenced = false;
      for (const f of fences) {
        if (f.generation === generation) fenced = true;
      }
      if (fenced) {
        // Registered before: the fences of the scan had this one already.
        if (unchanged) position = txid;
        break;
      }
      const next = { generation, fences: [...fences, { generation, txid }] };
      if (await this.writeGenerationObject(next, cur?.etag ?? null)) {
        if (unchanged) position = txid;
        break;
      }
    }
    this.logger.debug('registered generation', { generation, txid, position });
    return position;
  }

  /** Returns the generation this client remembers for an object, by key and ETag, if any. */
  private cachedGeneration(key: string, etag: string | undefined): bigint | undefined {
    return etag ? this.objectGenerations.get(`${key}\n${etag}`) : undefined;
  }

  /**
   * Reads the generation of an object from the store (from `ltx-generation`),
   * or returns null if it is gone, and remembers it.
   */
  private async objectGeneration(key: string, etag: string | undefined): Promise<bigint | null> {
    let head;
    try {
      head = await this.client.send(new HeadObjectCommand({ Bucket: this.bucket, Key: key }));
    } catch (err) {
      if (isNotFound(err)) return null;
      throw err;
    }
    const generation = metadataGeneration(head.Metadata);
    this.rememberGeneration(key, head.ETag ?? etag, generation);
    return generation;
  }

  private rememberGeneration(key: string, etag: string | undefined, generation: bigint): void {
    if (!etag) return;
    if (this.objectGenerations.size >= GENERATION_CACHE_SIZE) this.objectGenerations.clear();
    this.objectGenerations.set(`${key}\n${etag}`, generation);
  }

  /**
   * Lists the LTX files of a level. When the replica has fences, files ending
   * above the lowest fence need their generation (a HeadObject request, cached
   * per key and ETag), and those written by a superseded writer are skipped.
   */
  async *ltxFiles(opts: LTXFilesOptions): AsyncIterable<FileInfo> {
    const fences = (await this.readGenerationObject())?.state.fences ?? [];
    yield* this.listLevel(opts, fences);
  }

  /**
   * Returns the highest TXID among the LTX files visible on the replica,
   * across all levels (0 when it has none). The files it counted were all
   * visible under one generation object that did not change while they were
   * listed: the object is read before the first level and again after the
   * last one, and when it changed meanwhile (a generation registered, a fence
   * recorded) the TXID is discarded and the levels are scanned again. After
   * {@link SCAN_ATTEMPTS} scans which a change interrupted, it fails with
   * {@link ErrReplicaChanging}, which the caller may retry: no TXID is
   * returned which a fence recorded meanwhile could hide. Only the highest
   * TXID is kept while it lists, never the files, and nothing is kept
   * afterwards.
   */
  async maxTXID(): Promise<bigint> {
    for (let attempt = 0; attempt < SCAN_ATTEMPTS; attempt++) {
      const before = await this.readGenerationObject();
      const txid = await this.maxVisibleTXID(before?.state.fences ?? []);
      const after = await this.readGenerationObject();
      if (sameGenerationObject(before, after)) return txid;
      this.logger.debug('generation object changed during a scan of the levels', { attempt });
    }
    throw new ErrReplicaChanging(SCAN_ATTEMPTS);
  }

  /**
   * Lists in one operation the files of the levels `minLevel` to `maxLevel`
   * (all of them by default) which end above `after`, in the order of the
   * levels. They were all visible under one generation object that did not
   * change while they were listed, as the files {@link maxTXID} counts: the
   * object is read before and after the listing, and what was listed is
   * discarded and listed again when it changed. After {@link SCAN_ATTEMPTS}
   * listings which a change interrupted, it fails with
   * {@link ErrReplicaChanging}, which the caller may retry: it never returns
   * a listing it could not check.
   *
   * The levels are listed with one request for each 1000 objects of the
   * replica, and a file ending at or below `after` costs nothing more: its
   * generation is not asked for. Only the files returned are kept.
   */
  async ltxFilesAbove(opts: LTXFilesAboveOptions): Promise<FileInfo[]> {
    const minLevel = opts.minLevel ?? 0;
    const maxLevel = opts.maxLevel ?? SnapshotLevel;
    for (let attempt = 0; attempt < SCAN_ATTEMPTS; attempt++) {
      const before = await this.readGenerationObject();
      const fences = before?.state.fences ?? [];
      const lowestFence = lowestFenceTXID(fences);
      const files: FileInfo[] = [];
      for await (const page of this.listLevels()) {
        const wanted: ListedFile[] = [];
        for (const file of page) {
          const { level, maxTXID } = file.info;
          if (level >= minLevel && level <= maxLevel && maxTXID > opts.after) wanted.push(file);
        }
        const visible = await mapLimit(wanted, HEAD_CONCURRENCY, (file) => this.isVisible(file, fences, lowestFence, false));
        for (let i = 0; i < wanted.length; i++) {
          if (!visible[i]) continue;
          const { level, minTXID, maxTXID } = wanted[i].info;
          if (level === 0) this.rememberFile(minTXID, maxTXID, wanted[i].generation, wanted[i].info.size);
          files.push(wanted[i].info);
        }
      }
      const after = await this.readGenerationObject();
      if (sameGenerationObject(before, after)) return files;
      this.logger.debug('generation object changed during a listing of the levels', { attempt });
    }
    throw new ErrReplicaChanging(SCAN_ATTEMPTS);
  }

  /**
   * Returns the highest TXID among the files of all the levels which `fences`
   * leave visible, with no look at the generation object: the caller reads
   * it, and checks it again before it relies on the result.
   *
   * The levels are listed with one request for each 1000 objects, and only
   * the highest TXID is kept from one page to the next. A file which ends at
   * or below the highest TXID found so far cannot raise it, whatever its
   * generation, so its generation is not asked for: the files of a page are
   * looked at from the highest TXID down, until one is visible. The few
   * generations it needs are read from the store, never from the cache: the
   * TXID becomes a fence, or the position a writer starts from.
   */
  private async maxVisibleTXID(fences: readonly GenerationFence[]): Promise<bigint> {
    const lowestFence = lowestFenceTXID(fences);
    let txid = 0n;
    for await (const page of this.listLevels()) {
      const above: ListedFile[] = [];
      for (const file of page) {
        if (file.info.maxTXID > txid) above.push(file);
      }
      above.sort((a, b) => (a.info.maxTXID > b.info.maxTXID ? -1 : a.info.maxTXID < b.info.maxTXID ? 1 : 0));
      // One file first: the highest is visible unless a superseded writer left it. Then twice as many each time.
      let size = 1;
      for (let i = 0, found = false; i < above.length && !found; i += size, size = Math.min(size * 2, HEAD_CONCURRENCY)) {
        const batch = above.slice(i, i + size);
        const visible = await mapLimit(batch, HEAD_CONCURRENCY, (file) => this.isVisible(file, fences, lowestFence, true));
        for (let j = 0; j < batch.length && !found; j++) {
          if (!visible[j]) continue;
          txid = batch[j].info.maxTXID;
          found = true;
        }
      }
    }
    return txid;
  }

  /**
   * Whether `fences` leave a listed file visible. A file ending at or below
   * the lowest fence is, whatever its generation; another one needs its
   * generation (a HeadObject request, cached per key and ETag).
   *
   * The cache can be wrong: an object replaced with the same bytes keeps its
   * key and its ETag, with another generation.
   *  - A cached generation which hides the file is never trusted: a newer
   *    writer replaces the hidden file of a superseded one (`commitFenced`),
   *    and the file it acknowledged would stay hidden. The generation is read
   *    again from the store. That replacement only raises the generation, so
   *    a cached generation which leaves the file visible stays right after
   *    it.
   *  - A cached generation which leaves the file visible is wrong only when
   *    the object was deleted, then written again with the same bytes by a
   *    writer of a lower generation (a delayed upload, an unfenced writer).
   *    With `fresh`, the cache is not used at all, which rules that out too:
   *    the scans of the position ask for it, since they need few generations,
   *    and what they return becomes a fence, or the TXID a writer starts
   *    from. The listings keep the cached answer, as they always did.
   */
  private async isVisible(
    file: ListedFile,
    fences: readonly GenerationFence[],
    lowestFence: bigint | null,
    fresh: boolean,
  ): Promise<boolean> {
    if (lowestFence === null || file.info.maxTXID <= lowestFence) return true;
    // A name with a generation never changes hands: nothing to ask the store.
    if (file.generation !== null) return isFenced(fences, file.generation, file.info.maxTXID);
    if (!fresh) {
      const cached = this.cachedGeneration(file.key, file.etag);
      if (cached !== undefined && isFenced(fences, cached, file.info.maxTXID)) return true;
    }
    const generation = await this.objectGeneration(file.key, file.etag);
    return generation !== null && isFenced(fences, generation, file.info.maxTXID);
  }

  /**
   * Lists the LTX files of every level with one listing of their common
   * prefix, a page of at most 1000 objects at a time, in the order of the
   * keys: level by level. Nothing is kept from one page to the next. Keys
   * which are not those of an LTX file of a level are skipped, as a listing
   * of each level skips them.
   */
  private async *listLevels(): AsyncIterable<ListedFile[]> {
    const prefix = `${this.prefix ? `${this.prefix}/` : ''}ltx/`;
    let token: string | undefined;
    do {
      const res = await this.client.send(
        new ListObjectsV2Command({
          Bucket: this.bucket,
          Prefix: prefix,
          ContinuationToken: token,
        }),
      );
      const page: ListedFile[] = [];
      for (const obj of res.Contents ?? []) {
        if (!obj.Key) continue;
        const rest = obj.Key.slice(prefix.length);
        const slash = rest.indexOf('/');
        if (slash < 0) continue;
        const level = Number(rest.slice(0, slash));
        // The directory of a level is its number, as `levelPrefix` writes it
        if (!Number.isInteger(level) || level < 0 || level > SnapshotLevel || String(level) !== rest.slice(0, slash)) continue;
        let minTXID: bigint;
        let maxTXID: bigint;
        let generation: bigint | null;
        try {
          ({ minTXID, maxTXID, generation } = parseObjectName(level, rest.slice(slash + 1)));
        } catch (err) {
          this.logger.debug('skipping a key which is not an ltx file', { key: obj.Key, err });
          continue;
        }
        page.push({
          key: obj.Key,
          etag: obj.ETag,
          generation,
          info: {
            level,
            minTXID,
            maxTXID,
            size: obj.Size ?? 0,
            createdAt: (obj.LastModified ?? new Date(0)).getTime(),
          },
        });
      }
      yield page;
      token = res.IsTruncated ? (res.NextContinuationToken ?? undefined) : undefined;
    } while (token);
  }

  /** Lists the LTX files of a level which `fences` leave visible. */
  private async *listLevel(opts: LTXFilesOptions, fences: readonly GenerationFence[]): AsyncIterable<FileInfo> {
    const prefix = this.levelPrefix(opts.level);
    let lowestFence: bigint | null = null;
    for (const f of fences) {
      if (lowestFence === null || f.txid < lowestFence) lowestFence = f.txid;
    }

    let token: string | undefined;
    do {
      const res = await this.client.send(
        new ListObjectsV2Command({
          Bucket: this.bucket,
          Prefix: prefix,
          ContinuationToken: token,
        }),
      );
      const page: ListedFile[] = [];
      for (const obj of res.Contents ?? []) {
        if (!obj.Key) continue;
        const name = obj.Key.slice(prefix.length);
        let minTXID: bigint;
        let maxTXID: bigint;
        let generation: bigint | null;
        try {
          ({ minTXID, maxTXID, generation } = parseObjectName(opts.level, name));
        } catch {
          continue; // skip non-conforming keys
        }
        if (minTXID < opts.seek) continue;
        page.push({
          key: obj.Key,
          etag: obj.ETag,
          generation,
          info: {
            level: opts.level,
            minTXID,
            maxTXID,
            size: obj.Size ?? 0,
            createdAt: (obj.LastModified ?? new Date(0)).getTime(),
          },
        });
      }

      let visible: boolean[] = page.map(() => true);
      if (lowestFence !== null) {
        const fence = lowestFence;
        visible = await mapLimit(page, HEAD_CONCURRENCY, (p) => this.isVisible(p, fences, fence, false));
      }
      for (let i = 0; i < page.length; i++) {
        if (!visible[i]) continue;
        const { minTXID, maxTXID, size } = page[i].info;
        if (opts.level === 0) this.rememberFile(minTXID, maxTXID, page[i].generation, size);
        yield page[i].info;
      }
      token = res.IsTruncated ? (res.NextContinuationToken ?? undefined) : undefined;
    } while (token);
  }

  async openLtxFile(opts: OpenLTXFileOptions): Promise<Readable> {
    const file = await this.readFile(opts);
    if (!(file instanceof Uint8Array)) return file;
    return Readable.from(file.length === 0 ? [] : [asBuffer(file)]);
  }

  async readLtxFile(opts: OpenLTXFileOptions): Promise<Uint8Array> {
    return readBody(await this.readFile(opts));
  }

  /** Keep buffered files as bytes and large S3 responses as streams until the caller chooses. */
  private async readFile(opts: OpenLTXFileOptions): Promise<Readable | Uint8Array> {
    let key = this.fileKey(opts.level, opts.minTXID, opts.maxTXID);
    try {
      key = await this.resolveKey(opts.level, opts.minTXID, opts.maxTXID);
    } catch (err) {
      throw new LTXError('open', key, opts.level, opts.minTXID, opts.maxTXID, err);
    }

    try {
      // A zero offset/size is a full read; no HeadObject round-trip needed.
      if (opts.offset === 0 && opts.size === 0) {
        const res = await this.client.send(new GetObjectCommand({ Bucket: this.bucket, Key: key }));
        if (opts.level !== 0) return res.Body as Readable;
        if (res.ContentLength === undefined) return await expandUnsized(res.Body, this.logger);
        if (res.ContentLength > MAX_SMALL_OBJECT_LIMIT) return res.Body as Readable;
        return expandFile(await readBody(res.Body));
      }

      // A file known to be a small object costs one request
      const known = opts.level === 0 ? this.fileGenerations?.get(this.cacheKey(opts.minTXID, opts.maxTXID)) : undefined;
      if (known?.small) {
        const file = await this.readSmallFile(key);
        if (file !== null) return filePart(file, opts.offset, opts.size);
      }
      return await this.openRange(key, opts);
    } catch (err) {
      throw new LTXError('open', key, opts.level, opts.minTXID, opts.maxTXID, err);
    }
  }

  /**
   * The file of a level-0 object of at most {@link MAX_SMALL_OBJECT_LIMIT}
   * bytes, expanded if it is stored compressed, or `null` for a larger
   * object. The range keeps a larger object from being downloaded.
   */
  private async readSmallFile(key: string): Promise<Uint8Array | null> {
    const res = await this.client.send(
      new GetObjectCommand({ Bucket: this.bucket, Key: key, Range: `bytes=0-${MAX_SMALL_OBJECT_LIMIT}` }),
    );
    // The answer to the range has one byte more than a small object at most, and is read to its end. A store which
    // ignored the range answers with the whole object: what is left of a large one is not read.
    const reader = new BodyReader(res.Body, this.logger);
    const body = await reader.upTo(MAX_SMALL_OBJECT_LIMIT + 2);
    if (!reader.ended) reader.close();
    const size = totalSize(res.ContentRange) ?? res.ContentLength ?? body.length;
    return size > MAX_SMALL_OBJECT_LIMIT || body.length > MAX_SMALL_OBJECT_LIMIT ? null : expandFile(body);
  }

  /** Reads a range of a file, which is one of the file and not of the object when it is stored compressed. */
  private async openRange(key: string, opts: OpenLTXFileOptions): Promise<Readable | Uint8Array> {
    // A range may end past the end of the object, and an open range reads to
    // its end, so no HeadObject round-trip is needed: a range starting past the
    // end fails with 416, and reads nothing.
    const end = opts.size > 0 ? String(opts.offset + opts.size - 1) : '';
    let res;
    try {
      res = await this.client.send(
        new GetObjectCommand({ Bucket: this.bucket, Key: key, Range: `bytes=${opts.offset}-${end}` }),
      );
    } catch (err) {
      if (!isInvalidRange(err)) throw err;
      // Past the end of the object, but not of the file if it is stored compressed
      const file = opts.level === 0 ? await this.readSmallFile(key) : null;
      return file === null ? new Uint8Array(0) : filePart(file, opts.offset, opts.size);
    }

    if (opts.level !== 0) return res.Body as Readable;
    const total = totalSize(res.ContentRange);
    if (total !== null && total > MAX_SMALL_OBJECT_LIMIT) return res.Body as Readable;

    // A small object, which may be compressed, or one whose size the store did not tell. No more of the range is
    // read than a small object has: a longer one is the range of a larger object, which is not compressed, and is
    // passed on as it comes.
    const reader = new BodyReader(res.Body, this.logger);
    const range = await reader.upTo(MAX_SMALL_OBJECT_LIMIT + 1);
    if (range.length > MAX_SMALL_OBJECT_LIMIT) return reader.ended ? range : reader.rest();

    // The object is asked for whole. The range was read to its end first: it does not hold a connection while the
    // other request waits for one, nor after that request failed.
    const file = await this.readSmallFile(key);
    if (file !== null) return filePart(file, opts.offset, opts.size);
    // A larger object, which is not compressed: the range is the one of the file
    if (total === null) return range;
    throw new Error(`object ${key} changed size while it was read`);
  }

  /**
   * Writes the files of several replicas in one call. S3 has no transaction
   * to write them in: the replicas are written at the same time, `concurrency`
   * of them at once, and the files of a replica one after the other, in the
   * order of the call. What the call saves is the look at the generation
   * after each file: a fenced replica is checked once, after the last of its
   * files landed, which acknowledges them all.
   *
   * Returns one result for each file, in order: its `info`, or the `error`
   * which left it out. **A file which is not written takes every later file
   * of its replica with it**, whichever client they come from: a replica
   * never gets a file whose predecessor in the call was not written, which
   * would leave a hole in its history. The files of the other replicas are
   * written all the same. When the generation of a replica is found
   * superseded after its files landed, they all get
   * {@link ErrGenerationSuperseded}: they are in the bucket, hidden from the
   * restores by the fence of the newer generation.
   *
   * The files of a call use the same S3 client, and the files of a replica
   * are written under one generation: the call rejects otherwise, before it
   * writes anything. A client which registers another generation while the
   * call runs has its later files left out. The call rejects for no file:
   * unlike its Postgres counterpart, there is nothing to roll back, and each
   * file has its own outcome. As with
   * {@link writeLtxFile}, a fenced file which exists already is kept when
   * it is part of the replica, and a file written without fencing replaces
   * the one which was there.
   */
  static async writeLtxFiles(
    files: readonly S3WriteLtxFile[],
    opts: S3WriteLtxFilesOptions = {},
  ): Promise<S3WriteLtxFileResult[]> {
    const concurrency = opts.concurrency ?? 16;
    if (!Number.isInteger(concurrency) || concurrency < 1) {
      throw new InvalidArgumentError('S3 replica client: the concurrency of writeLtxFiles must be a positive integer');
    }
    const results: S3WriteLtxFileResult[] = new Array(files.length);
    if (files.length === 0) return results;

    // The files of each replica, in the order of the call. A replica is a prefix of a bucket: the store is the
    // same for all, which is the only way to tell that two clients write the same replica.
    // The generation of each replica is the one its client has now: it stays the one of its files until they are
    // acknowledged, whatever the client registers while they wait for their turn or are written.
    const store = files[0].client.client;
    const byName = new Map<string, { generation: bigint | null; indexes: number[] }>();
    for (let i = 0; i < files.length; i++) {
      const { client } = files[i];
      if (client.client !== store) {
        throw new InvalidArgumentError('S3 replica client: the files of a call must use the same S3 client');
      }
      const name = `${client.bucket}\u0000${client.prefix}`;
      const replica = byName.get(name);
      if (replica === undefined) {
        byName.set(name, { generation: client.generation, indexes: [i] });
      } else {
        // A file written under a generation is only acknowledged with the ones before it: under two generations,
        // the later files could be acknowledged while the earlier ones are hidden by a fence.
        if (client.generation !== replica.generation) {
          throw new InvalidArgumentError('S3 replica client: the files of a replica must be written under one generation');
        }
        replica.indexes.push(i);
      }
    }
    const replicas = [...byName.values()];

    const writeReplica = async ({ generation, indexes }: { generation: bigint | null; indexes: number[] }): Promise<void> => {
      let failed = false;
      const first = files[indexes[0]].client;
      // The files which were written, all under `generation`.
      const written: number[] = [];
      for (const i of indexes) {
        const { client, level, minTXID, maxTXID, body } = files[i];
        if (failed) {
          results[i] = { error: new InvalidArgumentError('write ltx file: an earlier file of the replica was not written') };
          continue;
        }
        // The client registered another generation since the call began: the file would be written under it, as
        // one of the new owner.
        if (client.generation !== generation) {
          results[i] = { error: new InvalidArgumentError('write ltx file: the generation of the replica changed during the call') };
          failed = true;
          continue;
        }
        try {
          const info = await client.writeFile({ level, minTXID, maxTXID }, [body], false);
          results[i] = { info };
          written.push(i);
        } catch (err) {
          results[i] = { error: err instanceof Error ? err : new Error(String(err)) };
          failed = true;
        }
      }
      // The files are only acknowledged if the generation they were written under is still the latest after they
      // landed: one look at the replica tells it for all of them.
      if (generation !== null && written.length > 0) {
        try {
          await first.assertGenerationOf(generation);
        } catch (err) {
          const error = err instanceof Error ? err : new Error(String(err));
          for (const i of written) results[i] = { error };
        }
      }
    };

    let next = 0;
    const worker = async (): Promise<void> => {
      while (next < replicas.length) await writeReplica(replicas[next++]);
    };
    const workers: Promise<void>[] = [];
    for (let i = 0; i < Math.min(concurrency, replicas.length); i++) workers.push(worker());
    await Promise.all(workers);

    return results;
  }

  async writeLtxFile(opts: WriteLTXFileOptions, body: AsyncIterable<Uint8Array | string>): Promise<FileInfo> {
    return this.writeFile(opts, body, true);
  }

  /**
   * Writes a file. With `acknowledge`, a fenced write is followed by the look
   * at the generation which acknowledges it; without, that look is for the
   * caller to take, once, after the last of the files it writes.
   */
  private async writeFile(
    opts: WriteLTXFileOptions,
    body: AsyncIterable<Uint8Array | string> | Iterable<Uint8Array | string>,
    acknowledge: boolean,
  ): Promise<FileInfo> {
    const generation = this.generation;
    // A level-0 file named after its generation is the only one of its key: no other generation writes it.
    const inKey = generation !== null && this.generationInKey && opts.level === 0;
    const key = inKey
      ? this.generationFileKey(opts.minTXID, opts.maxTXID, generation)
      : this.fileKey(opts.level, opts.minTXID, opts.maxTXID);
    if (generation !== null && this.supersededBy !== null) {
      throw new ErrGenerationSuperseded(this.supersededBy);
    }

    // Capture the LTX header (timestamp) from the leading bytes, and stream the
    // rest. Small objects use a single PutObject; large objects (> 5 MiB) are
    // uploaded with the multipart API so the whole file is never buffered.
    let headerBytes: Uint8Array | null = null;
    let head: Uint8Array[] = [];
    let headLen = 0;

    let acc: Uint8Array[] = [];
    let accLen = 0;
    let size = 0;

    let uploadId: string | null = null;
    let completed = false;
    let partNumber = 0;
    const uploadedParts: Array<{ PartNumber: number; ETag: string }> = [];

    const uploadPart = async (buf: Uint8Array): Promise<void> => {
      partNumber++;
      const res = await this.client.send(
        new UploadPartCommand({
          Bucket: this.bucket,
          Key: key,
          UploadId: uploadId!,
          PartNumber: partNumber,
          Body: buf,
        }),
      );
      uploadedParts.push({ PartNumber: partNumber, ETag: res.ETag ?? `etag-${partNumber}` });
    };

    const metadataFor = (timestamp: number): Record<string, string> => {
      // The name of the file has its generation, and its header its timestamp
      if (inKey && this.smallUploads) return {};
      const metadata: Record<string, string> = { 'ltx-timestamp': String(timestamp) };
      if (generation !== null) metadata[GenerationMetadataKey] = generation.toString();
      return metadata;
    };

    try {
      for await (const chunk of body) {
        const bytes =
          typeof chunk === 'string' ? new TextEncoder().encode(chunk) : Uint8Array.from(chunk);
        if (bytes.length === 0) continue;
        size += bytes.length;

        if (headerBytes === null) {
          head.push(bytes);
          headLen += bytes.length;
          if (headLen >= HeaderSize) {
            headerBytes = concatBytes(head).subarray(0, HeaderSize);
            head = [];
            headLen = 0;
          }
        }

        acc.push(bytes);
        accLen += bytes.length;

        if (uploadId === null && accLen >= MULTIPART_MIN_PART_SIZE) {
          const res = await this.client.send(
            new CreateMultipartUploadCommand({
              Bucket: this.bucket,
              Key: key,
              Metadata: metadataFor(Number(unmarshalHeader(headerBytes!).timestamp)),
            }),
          );
          uploadId = res.UploadId;
          await uploadPart(concatBytes(acc));
          acc = [];
          accLen = 0;
        } else if (uploadId !== null && accLen >= MULTIPART_MIN_PART_SIZE) {
          await uploadPart(concatBytes(acc));
          acc = [];
          accLen = 0;
        }
      }

      if (headerBytes === null) {
        throw new Error('write ltx file: input too short to contain a header');
      }
      const timestamp = Number(unmarshalHeader(headerBytes).timestamp);

      // Multipart: upload any remaining bytes as the final part.
      if (uploadId !== null && accLen > 0) {
        await uploadPart(concatBytes(acc));
        acc = [];
        accLen = 0;
      }
      let buf = uploadId === null ? concatBytes(acc) : null;
      // Stored compressed only where that makes the object a small one, which it is not already: any other file is
      // read by ranges. A file above `maxFileSize` is not compressed to find out.
      const room = this.smallObjectLimit - metadataSize(metadataFor(timestamp));
      const tried = this.smallUploads && opts.level === 0 && buf !== null;
      if (tried && buf!.length > room && buf!.length <= this.smallUploadMaxFileSize) {
        const compressed = compressFile(buf!);
        if (compressed.length <= room) buf = compressed;
      }
      const stored = buf;

      // Creates the object: a single PutObject for small objects, otherwise
      // completes the multipart upload.
      const commit = async (condition: WriteCondition): Promise<{ ETag?: string }> => {
        if (stored !== null) {
          if (this.direct !== null) {
            const headers: Record<string, string> = { 'content-type': 'application/octet-stream' };
            for (const [name, value] of Object.entries(metadataFor(timestamp))) headers[`x-amz-meta-${name}`] = value;
            if ('IfNoneMatch' in condition) headers['if-none-match'] = condition.IfNoneMatch;
            if ('IfMatch' in condition) headers['if-match'] = condition.IfMatch;
            const sent = await this.direct.put(this.bucket, key, stored, headers, this.logger);
            if (sent !== null) return sent;
          }
          return this.client.send(
            new PutObjectCommand({
              Bucket: this.bucket,
              Key: key,
              Body: stored,
              ContentLength: stored.length,
              Metadata: metadataFor(timestamp),
              ...condition,
            }),
          );
        }
        return this.client.send(
          new CompleteMultipartUploadCommand({
            Bucket: this.bucket,
            Key: key,
            UploadId: uploadId!,
            MultipartUpload: { Parts: uploadedParts },
            ...condition,
          }),
        );
      };

      const info: FileInfo = {
        level: opts.level,
        minTXID: opts.minTXID,
        maxTXID: opts.maxTXID,
        // The size of the object, as a listing reports it: less than the file when it is stored compressed
        size: stored === null ? size : stored.length,
        createdAt: timestamp,
      };

      if (generation === null) {
        await commit({});
        completed = true;
        return info;
      }

      if (inKey) {
        // Written again by this generation, the file holds the same transactions: it replaces itself.
        await commit({});
        completed = true;
        this.rememberFile(opts.minTXID, opts.maxTXID, generation, info.size);
        if (acknowledge) await this.assertGenerationOf(generation);
        return info;
      }

      // A multipart upload first looks for an existing object, so that the
      // completion is not expected to fail (S3 may not keep the upload open).
      const existing = await this.commitFenced(key, opts, generation, commit, uploadId !== null);
      completed = existing === null;

      // The upload is only acknowledged if this generation is still the latest
      // after it landed: any generation registered later then sees the file.
      if (acknowledge) await this.assertGenerationOf(generation);
      return existing ?? info;
    } catch (err) {
      if (err instanceof ErrGenerationSuperseded) throw err;
      throw new LTXError('write', key, opts.level, opts.minTXID, opts.maxTXID, err);
    } finally {
      if (uploadId !== null && !completed) {
        await this.client
          .send(
            new AbortMultipartUploadCommand({
              Bucket: this.bucket,
              Key: key,
              UploadId: uploadId,
            }),
          )
          .catch(() => {});
      }
    }
  }

  /**
   * Creates a fenced LTX object with `If-None-Match: *`. If the key already
   * exists:
   *  - written by a higher generation: this client is superseded;
   *  - written by this generation (a retried upload), or by a lower one but
   *    still part of the replica: it holds the same transactions, so it is
   *    kept and its metadata returned;
   *  - otherwise it is a superseded writer's file, replaced with `If-Match`.
   * With `probe`, the key is checked with HeadObject before the first write.
   * Returns null when this call created the object.
   */
  private async commitFenced(
    key: string,
    opts: WriteLTXFileOptions,
    generation: bigint,
    commit: (condition: WriteCondition) => Promise<{ ETag?: string }>,
    probe: boolean,
  ): Promise<FileInfo | null> {
    let condition: WriteCondition = { IfNoneMatch: '*' };
    for (let attempt = 0; attempt < MAX_CONDITIONAL_ATTEMPTS; attempt++) {
      if (!probe) {
        try {
          const res = await commit(condition);
          this.rememberGeneration(key, res.ETag, generation);
          return null;
        } catch (err) {
          if (isConditionalConflict(err)) continue;
          if (!isPreconditionFailed(err)) throw err;
        }
      }
      probe = false;

      let head;
      try {
        head = await this.client.send(new HeadObjectCommand({ Bucket: this.bucket, Key: key }));
      } catch (err) {
        if (isNotFound(err)) {
          condition = { IfNoneMatch: '*' }; // deleted meanwhile
          continue;
        }
        throw err;
      }
      const existing = metadataGeneration(head.Metadata);
      if (existing > generation) throw this.superseded(existing);
      const fences = (await this.readGenerationObject())?.state.fences ?? [];
      if (existing === generation || isFenced(fences, existing, opts.maxTXID)) {
        const timestamp = Number(head.Metadata?.['ltx-timestamp']);
        return {
          level: opts.level,
          minTXID: opts.minTXID,
          maxTXID: opts.maxTXID,
          size: Number(head.ContentLength ?? 0),
          createdAt: Number.isFinite(timestamp)
            ? timestamp
            : (head.LastModified ?? new Date(0)).getTime(),
        };
      }
      this.logger.debug('replacing ltx file of a superseded writer', { key, generation: existing });
      condition = { IfMatch: String(head.ETag ?? '') };
    }
    throw new Error(`too many conflicting writes to ${key}`);
  }

  /**
   * Deletes LTX files. A fenced client first checks that its generation is
   * still the latest and fails with {@link ErrGenerationSuperseded} otherwise
   * (a deletion sent just before a new generation registers still applies).
   */
  async deleteLtxFiles(infos: FileInfo[]): Promise<void> {
    const objects: Array<{ Key: string }> = [];
    for (const info of infos) {
      objects.push({ Key: await this.resolveKey(info.level, info.minTXID, info.maxTXID) });
      if (info.level === 0) this.fileGenerations?.delete(this.cacheKey(info.minTXID, info.maxTXID));
    }
    for (let i = 0; i < objects.length; i += 1000) {
      await this.assertGeneration();
      await this.client.send(
        new DeleteObjectsCommand({
          Bucket: this.bucket,
          Delete: { Objects: objects.slice(i, i + 1000), Quiet: true },
        }),
      );
    }
  }

  /**
   * Deletes every replica under a prefix: every object whose key starts with
   * `prefix/`, which covers the replica at `prefix` and every replica under
   * it, generation objects (`generation.json`) and lease objects included
   * (unlike {@link deleteAll}, which keeps the generation). Resolves with the
   * sorted prefixes of the deleted replicas: those with an LTX file, a
   * generation object or a lease object.
   *
   * The generation objects are deleted last, so former writers stay fenced
   * while the files are deleted. Once they are gone, nothing fences those
   * writers anymore: a writer that is still running can upload again and
   * create the replica anew. Stop the writers first.
   *
   * With {@link S3DeletePrefixOptions.generation}, the deletion is fenced as
   * the deletions of a fenced client are, on a best-effort basis: the
   * generation object of each replica is read before deleting its first
   * object, and again before deleting the generation objects, and the
   * deletion fails with {@link ErrGenerationSuperseded} if it holds a higher
   * generation. S3 cannot check one object and delete another atomically, so
   * a generation registered between a check and a `DeleteObjects` request
   * does not stop it, and the replicas already processed stay deleted.
   */
  static async deletePrefix(opts: S3DeletePrefixOptions): Promise<string[]> {
    if (!opts.bucket) {
      throw new Error('S3 replica client: bucket is required');
    }
    const prefix = normalizePrefix(opts.prefix ?? '');
    if (prefix === '') {
      throw new Error('S3 replica client: deletePrefix requires a non-empty prefix');
    }
    const bucket = opts.bucket;
    const generation = opts.generation ?? null;
    const ownClient = opts.client === undefined;
    const client = createClient(opts);

    const replicas = new Set<string>();
    const checked = new Set<string>();
    const generationKeys: string[] = [];
    let pending: Array<{ Key: string }> = [];

    const assertReplica = async (replica: string): Promise<void> => {
      if (generation === null) return;
      let res;
      try {
        res = await client.send(
          new GetObjectCommand({ Bucket: bucket, Key: `${replica}/${GenerationObjectName}` }),
        );
      } catch (err) {
        if (isNotFound(err)) return;
        throw err;
      }
      const stored = decodeGenerationState(await readBody(res.Body)).generation;
      if (stored > generation) throw new ErrGenerationSuperseded(stored);
    };

    const flush = async (objects: Array<{ Key: string }>): Promise<void> => {
      for (let i = 0; i < objects.length; i += 1000) {
        const res = await client.send(
          new DeleteObjectsCommand({
            Bucket: bucket,
            Delete: { Objects: objects.slice(i, i + 1000), Quiet: true },
          }),
        );
        const failed = (res?.Errors ?? []) as Array<{ Key?: string; Code?: string; Message?: string }>;
        if (failed.length > 0) {
          const e = failed[0];
          throw new Error(`S3 replica client: failed to delete ${e.Key}: ${e.Code ?? ''} ${e.Message ?? ''}`.trim());
        }
      }
    };

    try {
      let token: string | undefined;
      do {
        const res = await client.send(
          new ListObjectsV2Command({ Bucket: bucket, Prefix: `${prefix}/`, ContinuationToken: token }),
        );
        for (const obj of (res.Contents ?? []) as Array<{ Key?: string }>) {
          const key = obj.Key;
          if (!key) continue;
          const replica = replicaOfKey(key);
          if (replica !== null) {
            replicas.add(replica);
            if (!checked.has(replica)) {
              await assertReplica(replica);
              checked.add(replica);
            }
          }
          if (key.endsWith(`/${GenerationObjectName}`)) {
            generationKeys.push(key);
            continue;
          }
          pending.push({ Key: key });
          if (pending.length >= 1000) {
            await flush(pending);
            pending = [];
          }
        }
        token = res.IsTruncated ? (res.NextContinuationToken ?? undefined) : undefined;
      } while (token);
      await flush(pending);

      for (const key of generationKeys) {
        await assertReplica(key.slice(0, -(GenerationObjectName.length + 1)));
      }
      await flush(generationKeys.map((Key) => ({ Key })));
    } finally {
      if (ownClient) (client as S3Client).destroy();
    }
    return [...replicas].sort();
  }

  /**
   * Deletes every object under the prefix except the generation object, so a
   * superseded writer stays fenced. A fenced client checks its generation
   * first, as {@link deleteLtxFiles} does.
   */
  async deleteAll(): Promise<void> {
    const prefix = this.prefix ? `${this.prefix}/` : '';
    const generationKey = this.generationKey();
    let token: string | undefined;
    do {
      const res = await this.client.send(
        new ListObjectsV2Command({ Bucket: this.bucket, Prefix: prefix, ContinuationToken: token }),
      );
      const contents = (res.Contents ?? []) as Array<{ Key?: string }>;
      const objects = contents
        .filter((o) => o.Key && o.Key !== generationKey)
        .map((o) => ({ Key: o.Key! }));
      for (let i = 0; i < objects.length; i += 1000) {
        await this.assertGeneration();
        await this.client.send(
          new DeleteObjectsCommand({
            Bucket: this.bucket,
            Delete: { Objects: objects.slice(i, i + 1000), Quiet: true },
          }),
        );
      }
      token = res.IsTruncated ? (res.NextContinuationToken ?? undefined) : undefined;
    } while (token);
  }
}

/**
 * Builds an S3ReplicaClient from parsed replica URL parts. `host` is the bucket,
 * `urlPath` is the prefix, `query` may carry `region`/`endpoint`, and `userinfo`
 * carries `accessKeyId:secretAccessKey`.
 */
export function newReplicaClientFromURL(
  _scheme: string,
  host: string,
  urlPath: string,
  query: URLSearchParams | null,
  userinfo: string | null,
): ReplicaClient {
  const opts: S3ReplicaClientOptions = {
    bucket: host,
    prefix: normalizePrefix(urlPath),
    region: query?.get('region') ?? undefined,
    endpoint: query?.get('endpoint') ?? undefined,
  };
  if (userinfo) {
    const [accessKeyId, secretAccessKey] = userinfo.split(':');
    opts.accessKeyId = accessKeyId;
    opts.secretAccessKey = secretAccessKey;
  }
  return new S3ReplicaClient(opts);
}

/** Whether a GetObject failed because its range starts past the end of the object. */
function isInvalidRange(err: unknown): boolean {
  const e = err as { name?: string; Code?: string; $metadata?: { httpStatusCode?: number } };
  return e?.name === 'InvalidRange' || e?.Code === 'InvalidRange' || e?.$metadata?.httpStatusCode === 416;
}
