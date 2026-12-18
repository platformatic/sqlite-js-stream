import { test, type TestContext } from 'node:test';
import assert from 'node:assert/strict';
import { randomBytes } from 'node:crypto';
import { createServer, type IncomingMessage, type ServerResponse } from 'node:http';
import type { AddressInfo } from 'node:net';
import type { Readable } from 'node:stream';
import { setImmediate } from 'node:timers/promises';
import { S3Client } from '@platformatic/fast-s3';

import { ErrGenerationSuperseded, ErrLeaseNotHeld, marshalHeader, type FileInfo, type Header } from '@platformatic/sqlite-js-stream';

import { GenerationObjectName, MAX_SMALL_OBJECT_LIMIT, S3Leaser, S3ReplicaClient, type S3ClientLike } from '../src/index.ts';

// The requests as a client of fast-s3 sends them, and its answers as the replica client reads them: the other tests
// use a store in memory, which no client stands in front of.

const credentials = { accessKeyId: 'AKIAIOSFODNN7EXAMPLE', secretAccessKey: 'wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY' };

function makeBody(txID: bigint, tail: Uint8Array = new Uint8Array(3)): Buffer {
  const hdr: Header = {
    version: 3,
    flags: 0,
    pageSize: 4096,
    commit: 1,
    minTXID: txID,
    maxTXID: txID,
    timestamp: 1700000000000n,
    preApplyChecksum: 0n,
    walOffset: 0n,
    walSize: 0n,
    walSalt1: 0,
    walSalt2: 0,
    nodeID: 0n,
  };
  return Buffer.concat([marshalHeader(hdr), tail]);
}

async function* iter(body: Uint8Array): AsyncIterable<Uint8Array> {
  yield body;
}

interface Received {
  method: string;
  url: string;
  headers: IncomingMessage['headers'];
  body: Buffer;
  /** The port the request came from: the same for two requests of one connection. */
  port: number;
}

type Answer = (req: Received, res: ServerResponse) => void;

/** An HTTP server standing for the store: it records the requests and answers them with `answer`. */
async function store(t: TestContext, answer: Answer): Promise<{ endpoint: string; requests: Received[] }> {
  const requests: Received[] = [];
  const server = createServer((req, res) => {
    const chunks: Buffer[] = [];
    req.on('data', (chunk: Buffer) => chunks.push(chunk));
    req.on('end', () => {
      const received = {
        method: req.method ?? '',
        url: req.url ?? '',
        headers: req.headers,
        body: Buffer.concat(chunks),
        port: req.socket.remotePort ?? 0,
      };
      requests.push(received);
      answer(received, res);
    });
  });
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
  t.after(() => {
    server.closeAllConnections();
    server.close();
  });
  return { endpoint: `http://127.0.0.1:${(server.address() as AddressInfo).port}`, requests };
}

/** A client of the store, closed after the test. */
function client(t: TestContext, endpoint: string): S3Client {
  const s3 = new S3Client({ endpoint, forcePathStyle: true, region: 'eu-west-1', credentials });
  t.after(() => s3.close());
  return s3;
}

test('a fenced write is an upload and a read of the generation', async (t) => {
  const generation = JSON.stringify({ generation: '1', fences: [{ generation: '1', txid: '0' }] });
  const { endpoint, requests } = await store(t, (req, res) => {
    if (req.method === 'PUT') {
      res.writeHead(200, { etag: '"abc"' }).end();
    } else {
      res.writeHead(200, { etag: '"gen"' }).end(generation);
    }
  });
  // The file as it is, with its metadata: the small form of an upload has its own tests
  const replica = new S3ReplicaClient({ bucket: 'bkt', prefix: 'my db', client: client(t, endpoint), generation: 1n, smallUploads: false });

  const body = makeBody(7n);
  const info = await replica.writeLtxFile({ level: 0, minTXID: 7n, maxTXID: 7n }, iter(body));

  assert.equal(info.size, body.length);
  assert.equal(requests.length, 2);

  const [put, get] = requests;
  assert.equal(put.method, 'PUT');
  assert.equal(put.url, '/bkt/my%20db/ltx/0/0000000000000007-0000000000000007.g0000000000000001.ltx');
  assert.deepEqual(put.body, body);
  assert.equal(put.headers['if-none-match'], undefined);
  assert.equal(put.headers['x-amz-meta-ltx-generation'], '1');
  assert.equal(put.headers['x-amz-meta-ltx-timestamp'], '1700000000000');
  assert.equal(put.headers['content-length'], String(body.length));
  assert.match(String(put.headers.authorization), /^AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE\/\d{8}\/eu-west-1\/s3\/aws4_request, /);

  assert.equal(get.method, 'GET');
  assert.equal(get.url, `/bkt/my%20db/${GenerationObjectName}`);
});

test('an upload refused because the file is there keeps the file', async (t) => {
  const generation = JSON.stringify({ generation: '1', fences: [{ generation: '1', txid: '0' }] });
  const { endpoint, requests } = await store(t, (req, res) => {
    if (req.method === 'PUT') {
      res.writeHead(412).end('<Error><Code>PreconditionFailed</Code></Error>');
    } else if (req.method === 'HEAD') {
      // The file there was written by this generation: an upload sent twice.
      res.writeHead(200, {
        etag: '"abc"',
        'content-length': '103',
        'x-amz-meta-ltx-generation': '1',
        'x-amz-meta-ltx-timestamp': '1700000000000',
      }).end();
    } else {
      res.writeHead(200, { etag: '"gen"' }).end(generation);
    }
  });
  const replica = new S3ReplicaClient({ bucket: 'bkt', prefix: 'db', client: client(t, endpoint), generation: 1n, generationInKey: false });

  const info = await replica.writeLtxFile({ level: 0, minTXID: 7n, maxTXID: 7n }, iter(makeBody(7n)));

  assert.deepEqual(info, { level: 0, minTXID: 7n, maxTXID: 7n, size: 103, createdAt: 1700000000000 });
  const methods: string[] = [];
  for (const req of requests) methods.push(req.method);
  assert.deepEqual(methods, ['PUT', 'HEAD', 'GET', 'GET']);
  assert.equal(requests[0].headers['if-none-match'], '*');
});

test('a generation object which does not exist is read as none', async (t) => {
  const { endpoint, requests } = await store(t, (_req, res) => {
    res.writeHead(404).end('<Error><Code>NoSuchKey</Code></Error>');
  });
  const replica = new S3ReplicaClient({ bucket: 'bkt', prefix: 'db', client: client(t, endpoint) });

  assert.equal(await replica.getGenerationState(), null);
  assert.equal(requests.length, 1);
});

test('a request which fails on a connection used before is sent again', async (t) => {
  let count = 0;
  const { endpoint, requests } = await store(t, (_req, res) => {
    count++;
    // The second request arrives on the connection of the first one: the store drops it unanswered.
    if (count === 2) return void res.socket?.destroy();
    res.writeHead(200, { etag: '"gen"' }).end('{"generation":"4","fences":[]}');
  });
  const replica = new S3ReplicaClient({ bucket: 'bkt', prefix: 'db', client: client(t, endpoint) });

  assert.equal((await replica.getGenerationState())?.generation, 4n);
  assert.equal((await replica.getGenerationState())?.generation, 4n);

  assert.equal(requests.length, 3);
});

test('the clients made from the options share their connections', async (t) => {
  const { endpoint, requests } = await store(t, (_req, res) => {
    res.writeHead(200, { etag: '"gen"' }).end('{"generation":"4","fences":[]}');
  });
  const options = { bucket: 'bkt', endpoint, region: 'eu-west-1', ...credentials };
  const a = new S3ReplicaClient({ ...options, prefix: 'a' });
  const b = new S3ReplicaClient({ ...options, prefix: 'b' });

  assert.equal((await a.getGenerationState())?.generation, 4n);
  // undici takes a connection again one turn of the event loop after its answer
  await setImmediate();
  assert.equal((await b.getGenerationState())?.generation, 4n);

  assert.equal(requests.length, 2);
  // The endpoint is an address: the bucket is in the path
  assert.equal(requests[0].url, `/bkt/a/${GenerationObjectName}`);
  assert.equal(requests[1].url, `/bkt/b/${GenerationObjectName}`);
  assert.match(String(requests[0].headers.authorization), /Credential=AKIAIOSFODNN7EXAMPLE\/\d{8}\/eu-west-1\/s3\/aws4_request/);
  assert.equal(requests[1].port, requests[0].port);
});

test('a client which only sends commands is refused', async () => {
  const sdk = { send: async () => ({}) } as unknown as S3ClientLike;
  assert.throws(() => new S3ReplicaClient({ bucket: 'bkt', client: sdk }), TypeError);
  await assert.rejects(S3ReplicaClient.deletePrefix({ bucket: 'bkt', prefix: 'db', client: sdk }), TypeError);
});

test('the stream of a file can be destroyed before its end, and its connection is used again', async (t) => {
  const file = makeBody(1n, randomBytes(4 * 1024 * 1024));
  const { endpoint, requests } = await store(t, (req, res) => {
    if (req.url?.endsWith(GenerationObjectName)) return void res.writeHead(404).end('<Error><Code>NoSuchKey</Code></Error>');
    res.writeHead(200, { etag: '"abc"', 'content-length': String(file.length) }).end(file);
  });
  const s3 = new S3Client({ endpoint, forcePathStyle: true, region: 'eu-west-1', credentials, connections: 1 });
  t.after(() => s3.close());
  const replica = new S3ReplicaClient({ bucket: 'bkt', prefix: 'db', client: s3 });

  const stream = await replica.openLtxFile({ level: 1, minTXID: 1n, maxTXID: 1n, offset: 0, size: 0 });
  const first = await stream[Symbol.asyncIterator]().next();
  assert.ok(first.value.length > 0 && first.value.length < file.length);
  stream.destroy();

  // The only connection of the client is free again
  assert.deepEqual(Buffer.from(await replica.readLtxFile({ level: 1, minTXID: 1n, maxTXID: 1n, offset: 0, size: 0 })), file);
  assert.equal(requests.length, 2);
});

// Against a real S3-compatible store when S3_ENDPOINT is set (with the credentials in the standard AWS environment
// variables), as CI does.
const endpoint = process.env.S3_ENDPOINT;
const bucket = process.env.S3_BUCKET ?? 'sqlite-js-stream-tests';
const skip = endpoint ? false : 'S3_ENDPOINT is not set';

let seq = 0;
/** The prefix of a replica of its own, deleted after the test. */
function root(t: TestContext): string {
  const prefix = `client/${process.pid}-${Date.now().toString(36)}-${seq++}`;
  t.after(() => S3ReplicaClient.deletePrefix({ bucket, prefix, endpoint }));
  return prefix;
}

if (endpoint) {
  const s3 = new S3Client({ endpoint, forcePathStyle: true });
  await s3.createBucket({ Bucket: bucket }).catch((err) => {
    if (err?.name !== 'BucketAlreadyOwnedByYou' && err?.name !== 'BucketAlreadyExists') throw err;
  }).finally(() => s3.close());
}

/** A replica client made from the options, as one made from a URL is: with no client of the caller. */
function real(prefix: string, generation: bigint | null = null, generationInKey = true): S3ReplicaClient {
  return new S3ReplicaClient({ bucket, prefix, endpoint, generation, generationInKey });
}

async function collect(stream: Readable): Promise<Buffer> {
  const chunks: Buffer[] = [];
  for await (const chunk of stream) chunks.push(chunk as Buffer);
  return Buffer.concat(chunks);
}

async function listed(replica: S3ReplicaClient, level: number): Promise<FileInfo[]> {
  const files: FileInfo[] = [];
  for await (const file of replica.ltxFiles({ level, seek: 0n, useMetadata: false })) files.push(file);
  return files;
}

test('a real store: files of every size are written, listed, read by ranges and deleted', { skip }, async (t) => {
  const replica = real(root(t));
  await replica.init();

  // A small object stored compressed, a level-0 file read by ranges, and a file uploaded in two parts
  const small = makeBody(1n, new Uint8Array(600));
  const medium = makeBody(2n, randomBytes(3 * MAX_SMALL_OBJECT_LIMIT));
  const large = makeBody(3n, randomBytes(6 * 1024 * 1024));
  const written = [
    await replica.writeLtxFile({ level: 0, minTXID: 1n, maxTXID: 1n }, iter(small)),
    await replica.writeLtxFile({ level: 0, minTXID: 2n, maxTXID: 2n }, iter(medium)),
    await replica.writeLtxFile({ level: 1, minTXID: 3n, maxTXID: 3n }, iter(large)),
  ];
  assert.ok(written[0].size <= MAX_SMALL_OBJECT_LIMIT && written[0].size < small.length);
  assert.equal(written[1].size, medium.length);
  assert.equal(written[2].size, large.length);

  // Another client, which remembers nothing of the files
  const reader = real(replica.prefix);
  const level0 = await listed(reader, 0);
  assert.deepEqual(level0.map((f) => [f.minTXID, f.size]), [[1n, written[0].size], [2n, medium.length]]);
  assert.deepEqual((await listed(reader, 1)).map((f) => [f.minTXID, f.size]), [[3n, large.length]]);
  assert.equal(await reader.maxTXID(), 3n);

  const files: Array<[number, bigint, Buffer]> = [[0, 1n, small], [0, 2n, medium], [1, 3n, large]];
  for (const [level, txid, body] of files) {
    const at = { level, minTXID: txid, maxTXID: txid };
    for (const client of [reader, real(replica.prefix)]) {
      assert.deepEqual(Buffer.from(await client.readLtxFile({ ...at, offset: 0, size: 0 })), body);
      assert.deepEqual(await collect(await client.openLtxFile({ ...at, offset: 100, size: 50 })), body.subarray(100, 150));
      assert.deepEqual(await collect(await client.openLtxFile({ ...at, offset: body.length - 10, size: 0 })), body.subarray(-10));
      assert.deepEqual(await collect(await client.openLtxFile({ ...at, offset: body.length - 10, size: 100 })), body.subarray(-10));
      assert.equal((await collect(await client.openLtxFile({ ...at, offset: body.length, size: 0 }))).length, 0);
    }
  }

  await reader.deleteLtxFiles([written[0], written[2]]);
  assert.deepEqual((await listed(replica, 0)).map((f) => f.minTXID), [2n]);
  assert.deepEqual(await listed(replica, 1), []);
  await replica.deleteAll();
  assert.equal(await real(replica.prefix).maxTXID(), 0n);
});

test('a real store: the conditional writes of a fenced client', { skip }, async (t) => {
  const prefix = root(t);
  const body = makeBody(1n);

  // Plain names: the upload is conditional, and a file which is there is looked at
  const first = real(prefix, 1n, false);
  assert.equal(await first.registerGeneration(1n), 0n);
  const info = await first.writeLtxFile({ level: 0, minTXID: 1n, maxTXID: 1n }, iter(body));
  assert.deepEqual(await first.writeLtxFile({ level: 0, minTXID: 1n, maxTXID: 1n }, iter(body)), info);

  const second = real(prefix, 2n, false);
  assert.equal(await second.registerGeneration(2n), 1n);
  assert.deepEqual(await second.getGenerationState(), {
    generation: 2n,
    fences: [{ generation: 1n, txid: 0n }, { generation: 2n, txid: 1n }],
  });
  await assert.rejects(first.writeLtxFile({ level: 0, minTXID: 2n, maxTXID: 2n }, iter(makeBody(2n))), ErrGenerationSuperseded);
  // The file of the superseded writer landed, and is hidden: the new writer replaces it
  assert.deepEqual((await listed(second, 0)).map((f) => f.minTXID), [1n]);
  await second.writeLtxFile({ level: 0, minTXID: 2n, maxTXID: 2n }, iter(makeBody(2n)));
  assert.deepEqual((await listed(second, 0)).map((f) => f.minTXID), [1n, 2n]);

  // Names with the generation, read by a client which did not write them
  const third = real(prefix, 3n);
  assert.equal(await third.registerGeneration(3n), 2n);
  await third.writeLtxFile({ level: 0, minTXID: 3n, maxTXID: 3n }, iter(makeBody(3n)));
  const reader = real(prefix);
  assert.equal(await reader.maxTXID(), 3n);
  assert.deepEqual(Buffer.from(await reader.readLtxFile({ level: 0, minTXID: 3n, maxTXID: 3n, offset: 0, size: 0 })), makeBody(3n));
});

test('a real store: a lease is acquired, renewed and released', { skip }, async (t) => {
  const prefix = root(t);
  const s3 = new S3Client({ endpoint, forcePathStyle: true });
  t.after(() => s3.close());
  const a = new S3Leaser({ bucket, prefix, client: s3, owner: 'a' });
  const b = new S3Leaser({ bucket, prefix, client: s3, owner: 'b' });

  const lease = await a.acquireLease();
  assert.equal(lease.owner, 'a');
  await assert.rejects(b.acquireLease(), { name: 'LeaseExistsError' });
  const renewed = await a.renewLease(lease);
  // The lease was written again: the one before it is not held anymore
  await assert.rejects(a.renewLease(lease), ErrLeaseNotHeld);
  await a.releaseLease(renewed);
  assert.equal((await b.acquireLease()).owner, 'b');
});
