/**
 * The two requests of an acknowledged write, sent without the request stack of
 * the AWS SDK: the upload of a small LTX file and the read of the generation
 * object. A write makes both, one after the other, so what each costs beyond
 * the network is paid by every transaction.
 *
 * The SDK client still decides everything about the destination: its endpoint
 * rules give the address of the bucket and the region to sign for, and its
 * credential provider gives the credentials, which it refreshes. A request is
 * then one SigV4 signature over a signed payload hash, sent on a kept-alive
 * connection.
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
import { Agent as HttpAgent, request as httpRequest, type IncomingHttpHeaders } from 'node:http';
import { Agent as HttpsAgent, request as httpsRequest } from 'node:https';

import { PutObjectCommand } from '@aws-sdk/client-s3';
import type { Logger } from '@platformatic/sqlite-js-stream';

/** How long direct requests are not attempted after one the SDK had to send again. */
const PAUSE_MS = 30_000;

/** As the SDK's default for its connections. */
const MAX_SOCKETS = 50;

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
  secure: boolean;
  hostname: string;
  port: number;
  /** The `Host` header. */
  host: string;
  /** The path of the bucket, without a trailing slash: empty when the bucket is in the host name. */
  basePath: string;
  region: string;
}

interface Response {
  status: number;
  headers: IncomingHttpHeaders;
  body: Buffer;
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

const instances = new WeakMap<object, DirectRequests>();

/** Sends the requests of a write to the buckets of one SDK client. */
export class DirectRequests {
  private readonly config: SdkConfig;
  private readonly targets = new Map<string, Promise<Target | null>>();
  private httpAgent: HttpAgent | null = null;
  private httpsAgent: HttpsAgent | null = null;
  private pausedUntil = 0;

  private constructor(config: SdkConfig) {
    this.config = config;
  }

  /**
   * The direct requests of a client, shared by every replica client which
   * uses it, as its connections are. `null` for a client which is not an AWS
   * SDK v3 one, e.g. a fake injected by a test: it gets every request.
   */
  static for(client: unknown): DirectRequests | null {
    const config = sdkConfig(client);
    if (config === null) return null;
    let direct = instances.get(client as object);
    if (direct === undefined) {
      direct = new DirectRequests(config);
      instances.set(client as object, direct);
    }
    return direct;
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
    if (res.status === 200) return { ETag: res.headers.etag };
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
    if (res.status === 200) return { Body: res.body, ETag: res.headers.etag };
    if (res.status === 404) throw new DirectRequestError('NoSuchKey', 404, 'GET', key);
    return this.pause('GET', key, `status ${res.status}`, logger);
  }

  /** Closes the idle connections. Requests may still be sent afterwards. */
  destroy(): void {
    this.httpAgent?.destroy();
    this.httpsAgent?.destroy();
    this.httpAgent = null;
    this.httpsAgent = null;
  }

  private pause(method: string, key: string, reason: unknown, logger: Logger): null {
    this.pausedUntil = Date.now() + PAUSE_MS;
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
        // A connection the store closed while it was idle fails the request sent on it: once more, on another one.
        if (!(err as { reusedSocket?: boolean }).reusedSocket) throw err;
        logger.debug('s3 direct request failed on a kept-alive connection, sending it again', { method, key, err });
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
    const secure = url.protocol === 'https:';
    return {
      secure,
      hostname: url.hostname.replace(/^\[|\]$/g, ''),
      port: url.port === '' ? (secure ? 443 : 80) : Number(url.port),
      host: url.host,
      basePath: url.pathname.replace(/\/+$/, ''),
      region: scheme.signingRegion,
    };
  }

  private send(
    target: Target,
    method: string,
    path: string,
    headers: Record<string, string>,
    body: Uint8Array | null,
  ): Promise<Response> {
    return new Promise((resolve, reject) => {
      const options = { hostname: target.hostname, port: target.port, method, path, headers };
      let req;
      if (target.secure) {
        this.httpsAgent ??= new HttpsAgent({ keepAlive: true, maxSockets: MAX_SOCKETS });
        req = httpsRequest({ ...options, agent: this.httpsAgent });
      } else {
        this.httpAgent ??= new HttpAgent({ keepAlive: true, maxSockets: MAX_SOCKETS });
        req = httpRequest({ ...options, agent: this.httpAgent });
      }
      const sent = req;
      let answered = false;
      sent.on('response', (res) => {
        answered = true;
        const chunks: Buffer[] = [];
        res.on('data', (chunk: Buffer) => chunks.push(chunk));
        res.on('end', () => resolve({ status: res.statusCode ?? 0, headers: res.headers, body: Buffer.concat(chunks) }));
        res.on('error', reject);
      });
      sent.on('error', (err) => {
        // Only a request which got no answer on a connection used before is worth sending again.
        if (!answered && sent.reusedSocket) (err as { reusedSocket?: boolean }).reusedSocket = true;
        reject(err);
      });
      sent.end(body ?? undefined);
    });
  }
}
