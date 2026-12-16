import { test } from 'node:test';
import assert from 'node:assert/strict';
import { GetObjectCommand, PutObjectCommand } from '@aws-sdk/client-s3';

import {
  ErrGenerationSuperseded,
  InvalidArgumentError,
  marshalHeader,
  type Header,
} from '@platformatic/sqlite-js-stream';

import { GenerationObjectName, S3ReplicaClient } from '../src/index.ts';
import { MemoryS3 } from './helpers/memory-s3.ts';

function makeBody(txID: bigint, size = 16, timestamp = 1700000000000): Uint8Array {
  const hdr: Header = {
    version: 3,
    flags: 0,
    pageSize: 4096,
    commit: 1,
    minTXID: txID,
    maxTXID: txID,
    timestamp: BigInt(timestamp),
    preApplyChecksum: 0n,
    walOffset: 0n,
    walSize: 0n,
    walSalt1: 0,
    walSalt2: 0,
    nodeID: 0n,
  };
  const header = marshalHeader(hdr);
  const body = new Uint8Array(header.length + size);
  body.set(header, 0);
  for (let i = 0; i < size; i++) body[header.length + i] = (i + Number(txID)) % 251;
  return body;
}

function file(client: S3ReplicaClient, txID: bigint, body = makeBody(txID)) {
  return { client, level: 0, minTXID: txID, maxTXID: txID, body };
}

async function read(client: S3ReplicaClient, txID: bigint): Promise<Uint8Array> {
  const chunks: Uint8Array[] = [];
  for await (const chunk of await client.openLtxFile({ level: 0, minTXID: txID, maxTXID: txID, offset: 0, size: 0 })) {
    chunks.push(chunk as Uint8Array);
  }
  return Buffer.concat(chunks);
}

async function txIDs(client: S3ReplicaClient): Promise<bigint[]> {
  const ids: bigint[] = [];
  for await (const info of client.ltxFiles({ level: 0, seek: 0n, useMetadata: false })) ids.push(info.minTXID);
  return ids;
}

function isGenerationRead(command: unknown, prefix: string): boolean {
  return command instanceof GetObjectCommand && command.input.Key === `${prefix}/${GenerationObjectName}`;
}

test('writeLtxFiles writes the files of several replicas in one call', async () => {
  const s3 = new MemoryS3();
  const a = new S3ReplicaClient({ bucket: 'b', prefix: 'a', client: s3 });
  const b = new S3ReplicaClient({ bucket: 'b', prefix: 'b', client: s3, generation: 1n });
  await b.registerGeneration(1n);

  const files = [file(a, 1n), file(b, 1n), file(a, 2n), file(b, 2n, makeBody(2n, 4096, 1700000001000))];
  const results = await S3ReplicaClient.writeLtxFiles(files);

  assert.deepEqual(results, [
    { info: { level: 0, minTXID: 1n, maxTXID: 1n, size: files[0].body.length, createdAt: 1700000000000 } },
    { info: { level: 0, minTXID: 1n, maxTXID: 1n, size: files[1].body.length, createdAt: 1700000000000 } },
    { info: { level: 0, minTXID: 2n, maxTXID: 2n, size: files[2].body.length, createdAt: 1700000000000 } },
    { info: { level: 0, minTXID: 2n, maxTXID: 2n, size: files[3].body.length, createdAt: 1700000001000 } },
  ]);
  assert.deepEqual(await txIDs(a), [1n, 2n]);
  assert.deepEqual(await txIDs(b), [1n, 2n]);
  assert.deepEqual(await read(a, 2n), Buffer.from(files[2].body));
  assert.deepEqual(await read(b, 2n), Buffer.from(files[3].body));

  assert.deepEqual(await S3ReplicaClient.writeLtxFiles([]), []);
});

test('writeLtxFiles looks at the generation of a replica once, after the last of its files', async () => {
  const s3 = new MemoryS3();
  const client = new S3ReplicaClient({ bucket: 'b', prefix: 'db', client: s3, generation: 1n });
  await client.registerGeneration(1n);

  const events: string[] = [];
  s3.onSend = (command) => {
    if (isGenerationRead(command, 'db')) events.push('generation');
    if (command instanceof PutObjectCommand && command.input.Key?.endsWith('.ltx')) events.push('file');
  };

  const results = await S3ReplicaClient.writeLtxFiles([file(client, 1n), file(client, 2n), file(client, 3n)]);
  assert.deepEqual(
    results.map((result) => result.info?.minTXID),
    [1n, 2n, 3n],
  );
  assert.deepEqual(events, ['file', 'file', 'file', 'generation']);

  // One file at a time looks after each of them
  events.length = 0;
  await client.writeLtxFile(
    { level: 0, minTXID: 4n, maxTXID: 4n },
    (async function* () {
      yield makeBody(4n);
    })(),
  );
  assert.deepEqual(events, ['file', 'generation']);
});

test('writeLtxFiles does not acknowledge the files of a replica superseded while they were written', async () => {
  const s3 = new MemoryS3();
  const old = new S3ReplicaClient({ bucket: 'b', prefix: 'db', client: s3, generation: 1n });
  const other = new S3ReplicaClient({ bucket: 'b', prefix: 'other', client: s3, generation: 1n });
  await old.registerGeneration(1n);
  await other.registerGeneration(1n);

  // A new owner registers its generation once the first file of the old one landed
  const owner = new S3ReplicaClient({ bucket: 'b', prefix: 'db', client: s3, generation: 2n });
  let registered = false;
  s3.onSend = async (command) => {
    if (
      !registered &&
      command instanceof PutObjectCommand &&
      /^db\/.*0000000000000002-0000000000000002\.g0000000000000001\.ltx$/.test(command.input.Key ?? '')
    ) {
      registered = true;
      await owner.registerGeneration(2n);
    }
  };

  const results = await S3ReplicaClient.writeLtxFiles([file(old, 1n), file(other, 1n), file(old, 2n)]);
  s3.onSend = null;

  assert.ok(registered, 'the key of a file is the one the test expects');
  assert.ok(results[0].error instanceof ErrGenerationSuperseded);
  assert.ok(results[2].error instanceof ErrGenerationSuperseded);
  assert.equal((results[0].error as ErrGenerationSuperseded).generation, 2n);
  assert.equal(results[1].info?.minTXID, 1n);

  // The client knows it from then on: nothing else of it is sent
  let sent = 0;
  s3.onSend = () => {
    sent++;
  };
  const again = await S3ReplicaClient.writeLtxFiles([file(old, 3n), file(old, 4n)]);
  assert.ok(again[0].error instanceof ErrGenerationSuperseded);
  assert.ok(again[1].error instanceof InvalidArgumentError);
  assert.equal(sent, 0);
});

test('writeLtxFiles leaves out the files of a replica which come after one which was not written', async () => {
  const s3 = new MemoryS3();
  const a = new S3ReplicaClient({ bucket: 'b', prefix: 'a', client: s3 });
  const b = new S3ReplicaClient({ bucket: 'b', prefix: 'b', client: s3 });
  // Another client of the same replica: its files are after those of the first one all the same
  const sameAsA = new S3ReplicaClient({ bucket: 'b', prefix: 'a', client: s3 });

  const results = await S3ReplicaClient.writeLtxFiles([
    file(a, 1n),
    file(a, 2n, new Uint8Array(10)),
    file(b, 1n),
    file(sameAsA, 3n),
    file(b, 2n),
  ]);

  assert.equal(results[0].info?.minTXID, 1n);
  assert.match(results[1].error!.message, /too short to contain a header/);
  assert.ok(results[3].error instanceof InvalidArgumentError);
  assert.match(results[3].error.message, /an earlier file of the replica was not written/);
  assert.equal(results[2].info?.minTXID, 1n);
  assert.equal(results[4].info?.minTXID, 2n);
  assert.deepEqual(await txIDs(a), [1n]);
  assert.deepEqual(await txIDs(b), [1n, 2n]);
});

test('writeLtxFiles gives a failed upload as the result of its file, and writes the other replicas', async () => {
  const s3 = new MemoryS3();
  const a = new S3ReplicaClient({ bucket: 'b', prefix: 'a', client: s3 });
  const b = new S3ReplicaClient({ bucket: 'b', prefix: 'b', client: s3 });
  s3.onSend = (command) => {
    if (command instanceof PutObjectCommand && command.input.Key?.startsWith('a/')) {
      throw new Error('the store is away');
    }
  };

  const results = await S3ReplicaClient.writeLtxFiles([file(a, 1n), file(b, 1n), file(a, 2n)]);
  s3.onSend = null;

  assert.match(
    String((results[0].error as Error & { cause?: unknown }).cause ?? results[0].error),
    /the store is away/,
  );
  assert.equal(results[1].info?.minTXID, 1n);
  assert.match(results[2].error!.message, /an earlier file of the replica was not written/);
  assert.deepEqual(await txIDs(a), []);
});

test('writeLtxFiles writes the files of a replica in order, and at most `concurrency` replicas at once', async () => {
  const s3 = new MemoryS3();
  const clients: S3ReplicaClient[] = [];
  for (let i = 0; i < 6; i++) clients.push(new S3ReplicaClient({ bucket: 'b', prefix: `db-${i}`, client: s3 }));

  let inFlight = 0;
  let most = 0;
  const order: string[] = [];
  s3.onSend = async (command) => {
    if (!(command instanceof PutObjectCommand)) return;
    most = Math.max(most, ++inFlight);
    order.push(command.input.Key!);
    await new Promise((resolve) => setImmediate(resolve));
    inFlight--;
  };

  const files = [];
  for (let txID = 1n; txID <= 3n; txID++) for (const client of clients) files.push(file(client, txID));
  const results = await S3ReplicaClient.writeLtxFiles(files, { concurrency: 2 });
  s3.onSend = null;

  assert.ok(results.every((result) => result.info !== undefined));
  assert.equal(most, 2);
  for (let i = 0; i < 6; i++) {
    const mine = order.filter((key) => key.startsWith(`db-${i}/`));
    assert.deepEqual(mine, [...mine].sort());
    assert.equal(mine.length, 3);
  }

  await assert.rejects(S3ReplicaClient.writeLtxFiles(files, { concurrency: 0 }), InvalidArgumentError);
});

test('writeLtxFiles takes the files of a replica under one generation only', async () => {
  const s3 = new MemoryS3();
  const stale = new S3ReplicaClient({ bucket: 'b', prefix: 'db', client: s3, generation: 1n });
  const current = new S3ReplicaClient({ bucket: 'b', prefix: 'db', client: s3, generation: 2n });
  await stale.registerGeneration(1n);
  await current.registerGeneration(2n);

  // The file of the stale client would land and be hidden by the fence, and the one after it be acknowledged
  let sent = 0;
  s3.onSend = () => {
    sent++;
  };
  await assert.rejects(
    S3ReplicaClient.writeLtxFiles([file(stale, 1n), file(current, 2n)]),
    (err: Error) => err instanceof InvalidArgumentError && /under one generation/.test(err.message),
  );
  assert.equal(sent, 0);
  s3.onSend = null;
  assert.deepEqual(await txIDs(current), []);

  // Two clients of the same generation are one writer
  const same = new S3ReplicaClient({ bucket: 'b', prefix: 'db', client: s3, generation: 2n });
  const results = await S3ReplicaClient.writeLtxFiles([file(current, 1n), file(same, 2n)]);
  assert.deepEqual(
    results.map((result) => result.info?.minTXID),
    [1n, 2n],
  );
});

test('writeLtxFiles takes the files of one S3 client only', async () => {
  const one = new MemoryS3();
  const other = new MemoryS3();
  const a = new S3ReplicaClient({ bucket: 'b', prefix: 'db', client: one });
  // The same bucket and prefix through another client: nothing tells that it is the same replica
  const b = new S3ReplicaClient({ bucket: 'b', prefix: 'db', client: other });

  await assert.rejects(
    S3ReplicaClient.writeLtxFiles([file(a, 1n, new Uint8Array(10)), file(b, 2n)]),
    (err: Error) => err instanceof InvalidArgumentError && /the same S3 client/.test(err.message),
  );
  assert.equal(one.objects.size, 0);
  assert.equal(other.objects.size, 0);
});

test('writeLtxFiles acknowledges a file against the generation it was written under', async () => {
  const s3 = new MemoryS3();
  const client = new S3ReplicaClient({ bucket: 'b', prefix: 'db', client: s3, generation: 1n });
  await client.registerGeneration(1n);

  // The client itself registers the next generation while its first file is on its way
  let registered = false;
  s3.onSend = async (command) => {
    if (!registered && command instanceof PutObjectCommand && command.input.Key?.endsWith('.ltx')) {
      registered = true;
      await client.registerGeneration(2n);
    }
  };
  const results = await S3ReplicaClient.writeLtxFiles([file(client, 1n), file(client, 2n)]);
  s3.onSend = null;

  // The file was written under the generation 1: the generation 2 of the client tells nothing of it
  assert.ok(registered);
  assert.ok(results[0].error instanceof ErrGenerationSuperseded);
  assert.equal((results[0].error as ErrGenerationSuperseded).generation, 2n);
  assert.match(results[1].error!.message, /the generation of the replica changed during the call/);
  assert.deepEqual(await txIDs(client), []);

  // The client is the owner under its new generation
  const again = await S3ReplicaClient.writeLtxFiles([file(client, 1n), file(client, 2n)]);
  assert.deepEqual(
    again.map((result) => result.info?.minTXID),
    [1n, 2n],
  );
  assert.deepEqual(await txIDs(client), [1n, 2n]);
});

test('writeLtxFiles writes nothing of a replica whose client changed generation while it waited', async () => {
  const s3 = new MemoryS3();
  const a = new S3ReplicaClient({ bucket: 'b', prefix: 'a', client: s3, generation: 1n });
  const b = new S3ReplicaClient({ bucket: 'b', prefix: 'b', client: s3, generation: 1n });
  await a.registerGeneration(1n);
  await b.registerGeneration(1n);

  // One replica at a time: while the first one is written, the client of the second registers the next generation
  let registered = false;
  const puts: string[] = [];
  s3.onSend = async (command) => {
    if (!(command instanceof PutObjectCommand) || !command.input.Key?.endsWith('.ltx')) return;
    puts.push(command.input.Key);
    if (!registered) {
      registered = true;
      await b.registerGeneration(2n);
    }
  };
  const results = await S3ReplicaClient.writeLtxFiles([file(a, 1n), file(b, 1n), file(b, 2n)], { concurrency: 1 });
  s3.onSend = null;

  // Its files were handed over under the generation 1: they are not written as the ones of the generation 2
  assert.equal(results[0].info?.minTXID, 1n);
  assert.match(results[1].error!.message, /the generation of the replica changed during the call/);
  assert.match(results[2].error!.message, /an earlier file of the replica was not written/);
  assert.deepEqual(
    puts.filter((key) => key.startsWith('b/')),
    [],
  );
  assert.deepEqual(await txIDs(b), []);
});

test('writeLtxFiles does not acknowledge a hidden file when its client changes generation during the last look', async () => {
  const s3 = new MemoryS3();
  const client = new S3ReplicaClient({ bucket: 'b', prefix: 'db', client: s3, generation: 1n });
  const owner = new S3ReplicaClient({ bucket: 'b', prefix: 'db', client: s3, generation: 2n });
  await client.registerGeneration(1n);

  // A new owner registers before the file lands, which hides it. Then the client registers that generation too,
  // while it reads the generation of the replica to acknowledge the file.
  let stage = 0;
  s3.onSend = async (command) => {
    if (stage === 0 && command instanceof PutObjectCommand && command.input.Key?.endsWith('.ltx')) {
      stage = 1;
      await owner.registerGeneration(2n);
      stage = 2;
    } else if (stage === 2 && isGenerationRead(command, 'db')) {
      stage = 3;
      await client.registerGeneration(2n);
    }
  };
  const results = await S3ReplicaClient.writeLtxFiles([file(client, 1n)]);
  s3.onSend = null;

  assert.equal(stage, 3);
  assert.ok(results[0].error instanceof ErrGenerationSuperseded);
  assert.equal((results[0].error as ErrGenerationSuperseded).generation, 2n);
  assert.deepEqual(await txIDs(owner), []);

  // One file at a time, the same way
  const single = new S3ReplicaClient({ bucket: 'b', prefix: 'single', client: s3, generation: 1n });
  const next = new S3ReplicaClient({ bucket: 'b', prefix: 'single', client: s3, generation: 2n });
  await single.registerGeneration(1n);
  stage = 0;
  s3.onSend = async (command) => {
    if (stage === 0 && command instanceof PutObjectCommand && command.input.Key?.endsWith('.ltx')) {
      stage = 1;
      await next.registerGeneration(2n);
      stage = 2;
    } else if (stage === 2 && isGenerationRead(command, 'single')) {
      stage = 3;
      await single.registerGeneration(2n);
    }
  };
  await assert.rejects(
    single.writeLtxFile(
      { level: 0, minTXID: 1n, maxTXID: 1n },
      (async function* () {
        yield makeBody(1n);
      })(),
    ),
    ErrGenerationSuperseded,
  );
  s3.onSend = null;
  assert.equal(stage, 3);
});
