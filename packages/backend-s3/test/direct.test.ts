import { test, type TestContext } from 'node:test';
import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { createServer, type IncomingMessage, type ServerResponse } from 'node:http';
import type { AddressInfo } from 'node:net';
import { GetObjectCommand, PutObjectCommand, S3Client } from '@aws-sdk/client-s3';
import { Agent, type Dispatcher } from 'undici';

import { marshalHeader, type Header, type Logger } from '@platformatic/sqlite-js-stream';

import { GenerationObjectName, S3ReplicaClient } from '../src/index.ts';
import { DirectRequests, authorization, encodeKey } from '../src/direct.ts';
import { MemoryS3 } from './helpers/memory-s3.ts';

const credentials = { accessKeyId: 'AKIAIOSFODNN7EXAMPLE', secretAccessKey: 'wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY' };

function makeBody(txID: bigint): Uint8Array {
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
  const header = marshalHeader(hdr);
  const body = new Uint8Array(header.length + 3);
  body.set(header, 0);
  return body;
}

async function* iter(body: Uint8Array): AsyncIterable<Uint8Array> {
  yield body;
}

interface Received {
  method: string;
  url: string;
  headers: IncomingMessage['headers'];
  body: Buffer;
}

type Answer = (req: Received, res: ServerResponse) => void;

/** An HTTP server standing for the store: it records the requests and answers them with `answer`. */
async function store(t: TestContext, answer: Answer): Promise<{ endpoint: string; requests: Received[] }> {
  const requests: Received[] = [];
  const server = createServer((req, res) => {
    const chunks: Buffer[] = [];
    req.on('data', (chunk: Buffer) => chunks.push(chunk));
    req.on('end', () => {
      const received = { method: req.method ?? '', url: req.url ?? '', headers: req.headers, body: Buffer.concat(chunks) };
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

/** An SDK client of the store whose own requests are recorded and answered by `send`, not sent. */
function sdkClient(t: TestContext, endpoint: string, send: (command: unknown) => unknown): { client: S3Client; sent: unknown[] } {
  const client = new S3Client({ endpoint, forcePathStyle: true, region: 'eu-west-1', credentials });
  const sent: unknown[] = [];
  client.send = (async (command: unknown) => {
    sent.push(command);
    return send(command);
  }) as S3Client['send'];
  t.after(() => client.destroy());
  return { client, sent };
}

const logs: unknown[][] = [];
const logger: Logger = {
  debug: (...args: unknown[]) => logs.push(args),
  info() {},
  warn() {},
  error() {},
};

// The examples of "Authenticating Requests: Using the Authorization Header (AWS Signature Version 4)" of the
// Amazon S3 API reference.
test('signs a GET as the example of the S3 reference', () => {
  const headers = {
    host: 'examplebucket.s3.amazonaws.com',
    range: 'bytes=0-9',
    'x-amz-content-sha256': 'e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855',
    'x-amz-date': '20130524T000000Z',
  };
  assert.equal(
    authorization('GET', '/test.txt', headers, credentials, 'us-east-1'),
    'AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20130524/us-east-1/s3/aws4_request, ' +
      'SignedHeaders=host;range;x-amz-content-sha256;x-amz-date, ' +
      'Signature=f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41',
  );
});

test('signs a PUT as the example of the S3 reference', () => {
  const headers = {
    date: 'Fri, 24 May 2013 00:00:00 GMT',
    host: 'examplebucket.s3.amazonaws.com',
    'x-amz-content-sha256': createHash('sha256').update('Welcome to Amazon S3.').digest('hex'),
    'x-amz-date': '20130524T000000Z',
    'x-amz-storage-class': 'REDUCED_REDUNDANCY',
  };
  assert.equal(
    authorization('PUT', `/${encodeKey('test$file.text')}`, headers, credentials, 'us-east-1'),
    'AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20130524/us-east-1/s3/aws4_request, ' +
      'SignedHeaders=date;host;x-amz-content-sha256;x-amz-date;x-amz-storage-class, ' +
      'Signature=98ad721746da40c64f1a55b78f14c238d841ea1380cd77a1b5971af0ece108bd',
  );
});

test('encodes each segment of a key and keeps its slashes', () => {
  assert.equal(encodeKey("a b/c+d/e(f)*'!~/é.ltx"), 'a%20b/c%2Bd/e%28f%29%2A%27%21~/%C3%A9.ltx');
});

test('a fenced write sends its upload and its read of the generation without the SDK', async (t) => {
  const generation = JSON.stringify({ generation: '1', fences: [{ generation: '1', txid: '0' }] });
  const { endpoint, requests } = await store(t, (req, res) => {
    if (req.method === 'PUT') {
      res.writeHead(200, { etag: '"abc"' }).end();
    } else {
      res.writeHead(200, { etag: '"gen"' }).end(generation);
    }
  });
  const { client, sent } = sdkClient(t, endpoint, () => {
    throw new Error('not expected');
  });
  // The file as it is, with its metadata: the small form of an upload has its own tests
  const replica = new S3ReplicaClient({ bucket: 'bkt', prefix: 'my db', client, generation: 1n, smallUploads: false });

  const body = makeBody(7n);
  const info = await replica.writeLtxFile({ level: 0, minTXID: 7n, maxTXID: 7n }, iter(body));

  assert.equal(info.size, body.length);
  assert.deepEqual(sent, []);
  assert.equal(requests.length, 2);

  const [put, get] = requests;
  assert.equal(put.method, 'PUT');
  assert.equal(put.url, '/bkt/my%20db/ltx/0/0000000000000007-0000000000000007.g0000000000000001.ltx');
  assert.deepEqual(put.body, Buffer.from(body));
  assert.equal(put.headers['if-none-match'], undefined);
  assert.equal(put.headers['x-amz-meta-ltx-generation'], '1');
  assert.equal(put.headers['x-amz-meta-ltx-timestamp'], '1700000000000');
  assert.equal(put.headers['content-length'], String(body.length));
  assert.equal(put.headers['x-amz-content-sha256'], createHash('sha256').update(body).digest('hex'));
  assert.match(
    String(put.headers.authorization),
    /^AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE\/\d{8}\/eu-west-1\/s3\/aws4_request, SignedHeaders=content-type;host;x-amz-content-sha256;x-amz-date;x-amz-meta-ltx-generation;x-amz-meta-ltx-timestamp, Signature=[0-9a-f]{64}$/,
  );

  assert.equal(get.method, 'GET');
  assert.equal(get.url, `/bkt/my%20db/${GenerationObjectName}`);

  // The signature is the one of the request as it was received.
  for (const req of requests) {
    const signed: Record<string, string> = {};
    const names = /SignedHeaders=([^,]+)/.exec(String(req.headers.authorization))![1].split(';');
    for (const name of names) signed[name] = String(req.headers[name]);
    assert.equal(authorization(req.method, req.url, signed, credentials, 'eu-west-1'), req.headers.authorization);
  }
});

test('an upload refused because the file is there is handled as with the SDK', async (t) => {
  const generation = JSON.stringify({ generation: '1', fences: [{ generation: '1', txid: '0' }] });
  const { endpoint, requests } = await store(t, (req, res) => {
    if (req.method === 'PUT') {
      res.writeHead(412).end('<Error><Code>PreconditionFailed</Code></Error>');
    } else {
      res.writeHead(200, { etag: '"gen"' }).end(generation);
    }
  });
  // The file there was written by this generation: an upload sent twice. It is kept.
  const { client, sent } = sdkClient(t, endpoint, () => ({
    Metadata: { 'ltx-generation': '1', 'ltx-timestamp': '1700000000000' },
    ContentLength: 103,
    ETag: '"abc"',
  }));
  const replica = new S3ReplicaClient({ bucket: 'bkt', prefix: 'db', client, generation: 1n, generationInKey: false });

  const info = await replica.writeLtxFile({ level: 0, minTXID: 7n, maxTXID: 7n }, iter(makeBody(7n)));

  assert.deepEqual(info, { level: 0, minTXID: 7n, maxTXID: 7n, size: 103, createdAt: 1700000000000 });
  assert.equal(sent.length, 1);
  assert.equal((sent[0] as object).constructor.name, 'HeadObjectCommand');
  const methods: string[] = [];
  for (const req of requests) methods.push(req.method);
  assert.deepEqual(methods, ['PUT', 'GET', 'GET']);
});

test('a generation object which does not exist is told as with the SDK', async (t) => {
  const { endpoint, requests } = await store(t, (_req, res) => {
    res.writeHead(404).end('<Error><Code>NoSuchKey</Code></Error>');
  });
  const { client, sent } = sdkClient(t, endpoint, () => {
    throw new Error('not expected');
  });
  const replica = new S3ReplicaClient({ bucket: 'bkt', prefix: 'db', client });

  assert.equal(await replica.getGenerationState(), null);
  assert.equal(requests.length, 1);
  assert.deepEqual(sent, []);
});

test('a request the store does not answer as expected is sent through the SDK, and so are the next ones', async (t) => {
  const { endpoint, requests } = await store(t, (_req, res) => {
    res.writeHead(503).end('<Error><Code>SlowDown</Code></Error>');
  });
  const { client, sent } = sdkClient(t, endpoint, (command) => {
    if (command instanceof PutObjectCommand) return { ETag: '"sdk"' };
    throw new Error('not expected');
  });
  const replica = new S3ReplicaClient({ bucket: 'bkt', prefix: 'db', client });
  replica.setLogger(logger);
  logs.length = 0;

  await replica.writeLtxFile({ level: 0, minTXID: 1n, maxTXID: 1n }, iter(makeBody(1n)));
  await replica.writeLtxFile({ level: 0, minTXID: 2n, maxTXID: 2n }, iter(makeBody(2n)));

  // The first upload was tried directly, then sent by the SDK; the second went to the SDK at once.
  assert.equal(requests.length, 1);
  assert.equal(sent.length, 2);
  for (const command of sent) {
    assert.ok(command instanceof PutObjectCommand);
    assert.equal(command.input.Bucket, 'bkt');
  }
  assert.equal(logs.length, 1);
  assert.match(String(logs[0][0]), /sending it through the SDK/);
});

test('a store which cannot be reached leaves the request to the SDK', async (t) => {
  const { endpoint } = await store(t, () => {});
  const unreachable = endpoint.replace(/:\d+$/, ':1');
  const { client, sent } = sdkClient(t, unreachable, (command) => {
    if (command instanceof GetObjectCommand) return { Body: new TextEncoder().encode('{"generation":"3","fences":[]}'), ETag: '"sdk"' };
    throw new Error('not expected');
  });
  const replica = new S3ReplicaClient({ bucket: 'bkt', prefix: 'db', client });

  assert.equal((await replica.getGenerationState())?.generation, 3n);
  assert.equal(sent.length, 1);
});

test('directRequests: false sends every request through the SDK', async (t) => {
  const { endpoint, requests } = await store(t, (_req, res) => {
    res.writeHead(200).end();
  });
  const { client, sent } = sdkClient(t, endpoint, () => ({ ETag: '"sdk"' }));
  const replica = new S3ReplicaClient({ bucket: 'bkt', prefix: 'db', client, directRequests: false });

  await replica.writeLtxFile({ level: 0, minTXID: 1n, maxTXID: 1n }, iter(makeBody(1n)));

  assert.equal(requests.length, 0);
  assert.equal(sent.length, 1);
});

test('a client which is not an SDK one gets every request', async () => {
  const s3 = new MemoryS3();
  assert.equal(DirectRequests.for(s3), null);
  const replica = new S3ReplicaClient({ bucket: 'bkt', prefix: 'db', client: s3 });
  await replica.registerGeneration(1n);
  await replica.writeLtxFile({ level: 0, minTXID: 1n, maxTXID: 1n }, iter(makeBody(1n)));
  assert.equal(await replica.maxTXID(), 1n);
});

test('a request which fails on a connection used before is sent again directly', async (t) => {
  let count = 0;
  const { endpoint, requests } = await store(t, (_req, res) => {
    count++;
    // The second request arrives on the connection of the first one: the store drops it unanswered.
    if (count === 2) return void res.socket?.destroy();
    res.writeHead(200, { etag: '"gen"' }).end('{"generation":"4","fences":[]}');
  });
  const { client, sent } = sdkClient(t, endpoint, () => {
    throw new Error('not expected');
  });
  const replica = new S3ReplicaClient({ bucket: 'bkt', prefix: 'db', client });

  assert.equal((await replica.getGenerationState())?.generation, 4n);
  assert.equal((await replica.getGenerationState())?.generation, 4n);

  assert.equal(requests.length, 3);
  assert.deepEqual(sent, []);
});

test('the direct requests are sent with the dispatcher of the options', async (t) => {
  const { endpoint, requests } = await store(t, (_req, res) => {
    res.writeHead(200, { etag: '"abc"' }).end();
  });
  const { client, sent } = sdkClient(t, endpoint, () => {
    throw new Error('not expected');
  });
  const agent = new Agent({ connections: 1 });
  t.after(() => agent.close());
  const dispatched: string[] = [];
  const dispatcher = agent.compose((dispatch) => (options, handler) => {
    dispatched.push(`${options.method} ${options.path}`);
    return dispatch(options, handler);
  }) as Dispatcher;
  const replica = new S3ReplicaClient({ bucket: 'bkt', prefix: 'db', client, directRequests: { dispatcher } });

  await replica.writeLtxFile({ level: 0, minTXID: 1n, maxTXID: 1n }, iter(makeBody(1n)));

  assert.deepEqual(dispatched, ['PUT /bkt/db/ltx/0/0000000000000001-0000000000000001.ltx']);
  assert.equal(requests.length, 1);
  assert.deepEqual(sent, []);
});

test('direct requests are tried again once the pause of the options is over', async (t) => {
  t.mock.timers.enable({ apis: ['Date'], now: 1_000_000 });
  let refuse = true;
  const { endpoint, requests } = await store(t, (_req, res) => {
    if (refuse) return void res.writeHead(503).end();
    res.writeHead(200, { etag: '"abc"' }).end();
  });
  const { client, sent } = sdkClient(t, endpoint, () => ({ ETag: '"sdk"' }));
  const replica = new S3ReplicaClient({ bucket: 'bkt', prefix: 'db', client, directRequests: { pause: 5_000 } });
  const write = (txid: bigint): Promise<unknown> =>
    replica.writeLtxFile({ level: 0, minTXID: txid, maxTXID: txid }, iter(makeBody(txid)));

  await write(1n);
  refuse = false;
  t.mock.timers.tick(4_999);
  await write(2n);
  // Refused once, then left to the SDK for the time of the pause
  assert.equal(requests.length, 1);
  assert.equal(sent.length, 2);

  t.mock.timers.tick(1);
  await write(3n);
  assert.equal(requests.length, 2);
  assert.equal(sent.length, 2);
});

test('the options of the direct requests are checked', (t) => {
  const client = new S3Client({ endpoint: 'http://127.0.0.1:1', forcePathStyle: true, region: 'eu-west-1', credentials });
  t.after(() => client.destroy());
  for (const directRequests of [{ pause: 0 }, { pause: 1.5 }, { pause: Number.NaN }]) {
    assert.throws(() => new S3ReplicaClient({ bucket: 'bkt', client, directRequests }), RangeError);
  }
});
