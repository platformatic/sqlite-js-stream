/**
 * The two requests of an acknowledged write, sent without the request stack of
 * the AWS SDK: the upload of a small LTX file and the read of the generation
 * object. A write makes both, one after the other, so what each costs beyond
 * the network is paid by every transaction.
 *
 * The SDK client still decides everything about the destination: its endpoint
 * rules give the address of the bucket and the region to sign for, and its
 * credential provider gives the credentials, which it refreshes. A request is
 * then one SigV4 signature over a signed payload hash, sent with undici on a
 * kept-alive connection.
 *
 * Only the answers which need no interpretation are handled here: a success,
 * and the statuses the replica client acts upon (404, 409, 412). For anything
 * else, a failed connection, a throttled or redirected request, credentials
 * the store refused, the caller is told to send the request through the SDK,
 * which retries and reports errors as before. Direct requests are then paused
 * for a while, so that a store which keeps refusing them is not asked twice
 * for every request.
 */

import { createHash, createHmac } from 'node:crypto';

import { PutObjectCommand } from '@aws-sdk/client-s3';
import type { Logger } from '@platformatic/sqlite-js-stream';
import { Agent, type Dispatcher } from 'undici';

/** How direct requests are sent, see {@link DirectRequests.for}. */
export interface DirectRequestsOptions {
  /**
   * The undici dispatcher the requests are sent with, which the caller closes.
   * By default they are sent with an `Agent` of `connections` connections to
   * a store, which the clients of the process with the same `connections`
   * share.
   */
  dispatcher?: Dispatcher;
  /**
   * The most connections to a store of the default dispatcher. Defaults to
   * 50, as the AWS SDK does for its own. Not used with a `dispatcher`.
   */
  connections?: number;
  /**
   * How long, in milliseconds, requests are left to the SDK after one it had
   * to send again, so that a store which keeps refusing direct requests is
   * not asked twice for every request. Defaults to 30,000.
   */
  pause?: number;
}

const DEFAULT_PAUSE_MS = 30_000;
const DEFAULT_CONNECTIONS = 50;

/**
 * The codes of the errors which tell that the connection of a request was
 * lost before its answer was read. A store closes the connections it kept
 * idle for too long, and the client may send a request on one at that very
 * moment: that request fails although nothing is wrong with it, and is sent
 * once more, on another connection.
 *
 * - `UND_ERR_SOCKET`: undici's own error, the other side closed the
 *   connection while a request was waiting for its answer.
 * - `ECONNRESET`: the same, when the store answers with a TCP reset.
 * - `EPIPE`: the request was being written to a connection already closed.
 *
 * Any other error, a refused connection, a timeout, a failed TLS handshake,
 * is not one of a connection which went stale, and goes to the SDK.
 */
const CONNECTION_LOST = new Set(['UND_ERR_SOCKET', 'ECONNRESET', 'EPIPE']);

/**
 * The default dispatchers, by their number of connections: the clients of a
 * process share their connections to a store, and not each a pool of its own.
 * An idle connection does not keep the process running.
 */
const agents = new Map<number, Agent>();

function defaultDispatcher(connections: number): Dispatcher {
  let agent = agents.get(connections);
  if (agent === undefined) {
    agent = new Agent({ connections });
    agents.set(connections, agent);
  }
  return agent;
}

/** The SHA-256 of an empty body: the payload hash SigV4 signs for a GET. */
const EMPTY_SHA256 = 'e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855';

/** The credentials a request is signed with. */
export interface DirectCredentials {
  accessKeyId: string;
  secretAccessKey: string;
  sessionToken?: string;
}

/** What of an AWS SDK v3 client's resolved configuration is used. */
interface SdkConfig {
  endpointProvider: (params: Record<string, unknown>) => {
    url: URL;
    properties?: { authSchemes?: Array<{ name?: string; signingName?: string; signingRegion?: string }> };
    headers?: Record<string, unknown>;
  };
  credentials: () => Promise<DirectCredentials>;
  [name: string]: unknown;
}

/** Where the objects of a bucket are, and the region requests to it are signed for. */
interface Target {
  /** The scheme, the host name and the port requests are sent to. */
  origin: string;
  /** The `Host` header. */
  host: string;
  /** The path of the bucket, without a trailing slash: empty when the bucket is in the host name. */
  basePath: string;
  region: string;
}

interface Response {
  status: number;
  etag: string | undefined;
  body: Uint8Array;
}

function positiveInteger(name: string, value: number): number {
  if (!Number.isSafeInteger(value) || value < 1) throw new RangeError(`${name} must be a positive integer, got ${value}`);
  return value;
}

/**
 * An answer of the store the replica client acts upon, shaped as the error
 * the SDK throws for it: a status code and the name of the S3 error.
 */
export class DirectRequestError extends Error {
  readonly $metadata: { httpStatusCode: number };

  constructor(name: string, status: number, method: string, key: string) {
    super(`${method} ${key}: ${name} (${status})`);
    this.name = name;
    this.$metadata = { httpStatusCode: status };
  }
}

/** Percent-encodes a path segment as SigV4 expects (RFC 3986 unreserved characters only). */
function encodeSegment(segment: string): string {
  return encodeURIComponent(segment).replace(/[!'()*]/g, (c) => `%${c.charCodeAt(0).toString(16).toUpperCase()}`);
}

/** The path of an object key: each of its segments encoded, the slashes kept. */
export function encodeKey(key: string): string {
  const segments = key.split('/');
  for (let i = 0; i < segments.length; i++) segments[i] = encodeSegment(segments[i]);
  return segments.join('/');
}

function sha256Hex(data: string | Uint8Array): string {
  return createHash('sha256').update(data).digest('hex');
}

function hmac(key: string | Uint8Array, data: string): Buffer {
  return createHmac('sha256', key).update(data).digest();
}

/** `YYYYMMDDTHHMMSSZ` */
export function amzDate(now: Date): string {
  return `${now.toISOString().slice(0, 19).replace(/[-:]/g, '')}Z`;
}

/**
 * The key requests of a day are signed with. Deriving it takes four HMACs, and
 * it only changes with the day, the region or the secret: the last one is kept.
 */
let lastSigningKey: { secret: string; scope: string; key: Buffer } | null = null;

function signingKey(secret: string, date: string, region: string): Buffer {
  const scope = `${date}/${region}/s3/aws4_request`;
  if (lastSigningKey !== null && lastSigningKey.secret === secret && lastSigningKey.scope === scope) {
    return lastSigningKey.key;
  }
  const key = hmac(hmac(hmac(hmac(`AWS4${secret}`, date), region), 's3'), 'aws4_request');
  lastSigningKey = { secret, scope, key };
  return key;
}

/**
 * Returns the `Authorization` header of a request to S3 (AWS Signature
 * Version 4). `headers` are the headers to sign, their names in lower case:
 * `host`, `x-amz-date` and `x-amz-content-sha256` must be among them. `path`
 * is the path of the request as it is sent, already encoded: S3 signs it as it
 * is.
 */
export function authorization(
  method: string,
  path: string,
  headers: Record<string, string>,
  credentials: DirectCredentials,
  region: string,
): string {
  const names = Object.keys(headers).sort();
  let canonicalHeaders = '';
  for (const name of names) canonicalHeaders += `${name}:${headers[name].trim().replace(/\s+/g, ' ')}\n`;
  const signedHeaders = names.join(';');
  const canonical = `${method}\n${path}\n\n${canonicalHeaders}\n${signedHeaders}\n${headers['x-amz-content-sha256']}`;

  const timestamp = headers['x-amz-date'];
  const date = timestamp.slice(0, 8);
  const scope = `${date}/${region}/s3/aws4_request`;
  const toSign = `AWS4-HMAC-SHA256\n${timestamp}\n${scope}\n${sha256Hex(canonical)}`;
  const signature = hmac(signingKey(credentials.secretAccessKey, date, region), toSign).toString('hex');
  return `AWS4-HMAC-SHA256 Credential=${credentials.accessKeyId}/${scope}, SignedHeaders=${signedHeaders}, Signature=${signature}`;
}

/** Whether `client` is an AWS SDK v3 client, whose configuration says where and how to send a request. */
function sdkConfig(client: unknown): SdkConfig | null {
  const config = (client as { config?: Record<string, unknown> } | null)?.config;
  if (config === null || typeof config !== 'object') return null;
  if (typeof config.endpointProvider !== 'function' || typeof config.credentials !== 'function') return null;
  return config as SdkConfig;
}

/** The value of a setting of the client: some are functions which resolve it. */
async function setting(value: unknown): Promise<unknown> {
  return typeof value === 'function' ? await (value as () => unknown)() : value;
}

/** Sends the requests of a write to the buckets of one SDK client. */
export class DirectRequests {
  private readonly config: SdkConfig;
  private readonly dispatcher: Dispatcher;
  private readonly pauseMs: number;
  private readonly targets = new Map<string, Promise<Target | null>>();
  private pausedUntil = 0;

  private constructor(config: SdkConfig, options: DirectRequestsOptions) {
    this.config = config;
    this.pauseMs = positiveInteger('pause', options.pause ?? DEFAULT_PAUSE_MS);
    this.dispatcher =
      options.dispatcher ?? defaultDispatcher(positiveInteger('connections', options.connections ?? DEFAULT_CONNECTIONS));
  }

  /**
   * The direct requests of a client. `null` for a client which is not an AWS
   * SDK v3 one, e.g. a fake injected by a test: it gets every request.
   */
  static for(client: unknown, options: DirectRequestsOptions = {}): DirectRequests | null {
    const config = sdkConfig(client);
    return config === null ? null : new DirectRequests(config, options);
  }

  /**
   * Creates or replaces an object with `body`. Resolves with its ETag, or with
   * `null` when the request is to be sent through the SDK. Rejects with a
   * {@link DirectRequestError} when a condition of the write failed (412) or
   * conflicted with a concurrent write (409).
   */
  async put(
    bucket: string,
    key: string,
    body: Uint8Array,
    headers: Record<string, string>,
    logger: Logger,
  ): Promise<{ ETag?: string } | null> {
    const res = await this.attempt('PUT', bucket, key, body, headers, logger);
    if (res === null) return null;
    if (res.status === 200) return { ETag: res.etag };
    if (res.status === 412) throw new DirectRequestError('PreconditionFailed', 412, 'PUT', key);
    if (res.status === 409) throw new DirectRequestError('ConditionalRequestConflict', 409, 'PUT', key);
    return this.pause('PUT', key, `status ${res.status}`, logger);
  }

  /**
   * Reads a whole object, meant for a small one. Resolves with `null` when the
   * request is to be sent through the SDK, and rejects with a
   * {@link DirectRequestError} when there is no such object (404).
   */
  async get(bucket: string, key: string, logger: Logger): Promise<{ Body: Uint8Array; ETag?: string } | null> {
    const res = await this.attempt('GET', bucket, key, null, {}, logger);
    if (res === null) return null;
    if (res.status === 200) return { Body: res.body, ETag: res.etag };
    if (res.status === 404) throw new DirectRequestError('NoSuchKey', 404, 'GET', key);
    return this.pause('GET', key, `status ${res.status}`, logger);
  }

  private pause(method: string, key: string, reason: unknown, logger: Logger): null {
    this.pausedUntil = Date.now() + this.pauseMs;
    logger.debug('s3 direct request not answered as expected, sending it through the SDK', { method, key, reason });
    return null;
  }

  private async attempt(
    method: 'GET' | 'PUT',
    bucket: string,
    key: string,
    body: Uint8Array | null,
    extra: Record<string, string>,
    logger: Logger,
  ): Promise<Response | null> {
    if (this.pausedUntil !== 0) {
      if (Date.now() < this.pausedUntil) return null;
      this.pausedUntil = 0;
    }
    try {
      const target = await this.target(bucket, logger);
      if (target === null) return null;
      const credentials = await this.config.credentials();

      const headers: Record<string, string> = {
        ...extra,
        host: target.host,
        'x-amz-content-sha256': body === null ? EMPTY_SHA256 : sha256Hex(body),
        'x-amz-date': amzDate(new Date()),
      };
      if (credentials.sessionToken) headers['x-amz-security-token'] = credentials.sessionToken;
      const path = `${target.basePath}/${encodeKey(key)}`;
      headers.authorization = authorization(method, path, headers, credentials, target.region);
      if (body !== null) headers['content-length'] = String(body.length);

      try {
        return await this.send(target, method, path, headers, body);
      } catch (err) {
        // See CONNECTION_LOST. Both requests can be sent twice: a GET, and a PUT of a whole object.
        if (!CONNECTION_LOST.has((err as { code?: string }).code ?? '')) throw err;
        logger.debug('s3 direct request failed on a lost connection, sending it again', { method, key, err });
        return await this.send(target, method, path, headers, body);
      }
    } catch (err) {
      return this.pause(method, key, err, logger);
    }
  }

  /**
   * Where the bucket is, asked once to the endpoint rules of the client.
   * `null` when a request to it needs more than a SigV4 signature for S3, e.g.
   * a directory bucket or an access point across regions: the SDK then sends
   * every request.
   */
  private target(bucket: string, logger: Logger): Promise<Target | null> {
    let target = this.targets.get(bucket);
    if (target === undefined) {
      target = this.resolveTarget(bucket).catch((err) => {
        logger.debug('s3 direct requests are off: the endpoint of the bucket cannot be resolved', { bucket, err });
        return null;
      });
      this.targets.set(bucket, target);
    }
    return target;
  }

  private async resolveTarget(bucket: string): Promise<Target | null> {
    // The parameters of the endpoint rules, read from the client as the SDK does for a PutObject.
    const params: Record<string, unknown> = {};
    const instructions = PutObjectCommand.getEndpointParameterInstructions() as Record<
      string,
      { type: string; name: string }
    >;
    for (const [param, { type, name }] of Object.entries(instructions)) {
      if (type === 'contextParams') continue;
      const value = await setting(this.config[name]);
      if (value === undefined || value === null) continue;
      if (name === 'endpoint') {
        const { protocol, hostname, port, path } = value as { protocol: string; hostname: string; port?: number; path: string };
        params[param] = `${protocol}//${hostname}${port ? `:${port}` : ''}${path}`;
      } else {
        params[param] = value;
      }
    }
    params.Bucket = bucket;

    const endpoint = this.config.endpointProvider(params);
    const schemes = endpoint.properties?.authSchemes ?? [];
    const scheme = schemes[0];
    if (schemes.length !== 1 || scheme.name !== 'sigv4' || scheme.signingName !== 's3' || !scheme.signingRegion) return null;
    if (endpoint.headers !== undefined && Object.keys(endpoint.headers).length > 0) return null;

    const url = endpoint.url;
    if (url.protocol !== 'https:' && url.protocol !== 'http:') return null;
    if (url.search !== '' || url.username !== '') return null;
    return {
      origin: url.origin,
      host: url.host,
      basePath: url.pathname.replace(/\/+$/, ''),
      region: scheme.signingRegion,
    };
  }

  private async send(
    target: Target,
    method: 'GET' | 'PUT',
    path: string,
    headers: Record<string, string>,
    body: Uint8Array | null,
  ): Promise<Response> {
    const res = await this.dispatcher.request({ origin: target.origin, method, path, headers, body });
    const etag = res.headers.etag;
    return { status: res.statusCode, etag: Array.isArray(etag) ? etag[0] : etag, body: await res.body.bytes() };
  }
}
