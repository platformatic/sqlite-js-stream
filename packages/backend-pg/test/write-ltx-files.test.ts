import { test, type TestContext } from 'node:test';
import assert from 'node:assert/strict';

import { ErrGenerationSuperseded, marshalHeader, type Header } from '@platformatic/sqlite-js-stream';

import type { Sql } from 'postgres';

import { PgReplicaClient, PgWriteLtxFilesError } from '../src/index.ts';
import { connectForTest } from './helpers/db.ts';

const skip = process.env.PG_URL ? false : 'PG_URL is not set';
// Own tables, so this file never creates the tables of the other test files concurrently.
const tablePrefix = 'batch_ltx';

let seq = 0;
function makePrefix(): string {
  return `batch/${Date.now().toString(36)}/${seq++}`;
}

function makeBody(txID: bigint, size: number, timestamp = 1700000000000): Uint8Array {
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
  for (let i = 0; i < size; i++) {
    body[header.length + i] = (i + Number(txID)) % 251;
  }
  return body;
}

function setup(t: TestContext, opts: { chunkSize?: number } = {}) {
  const sql = connectForTest(t);
  const client = (prefix: string, generation: bigint | null = null) =>
    new PgReplicaClient({ sql, prefix, generation, tablePrefix, ...opts });
  return { sql, client };
}

async function read(client: PgReplicaClient, txID: bigint): Promise<Uint8Array> {
  const chunks: Uint8Array[] = [];
  for await (const chunk of await client.openLtxFile({
    level: 0,
    minTXID: txID,
    maxTXID: txID,
    offset: 0,
    size: 0,
  })) {
    chunks.push(chunk as Uint8Array);
  }
  return Buffer.concat(chunks);
}

async function txIDs(client: PgReplicaClient): Promise<bigint[]> {
  const ids: bigint[] = [];
  for await (const info of client.ltxFiles({
    level: 0,
    seek: 0n,
    useMetadata: false,
  })) {
    ids.push(info.maxTXID);
  }
  return ids;
}

test('writeLtxFiles writes the files of several replicas in one call', { skip }, async (t) => {
  const { client } = setup(t, { chunkSize: 64 });
  const a = client(makePrefix());
  const b = client(makePrefix());
  const files = [
    {
      client: a,
      level: 0,
      minTXID: 1n,
      maxTXID: 1n,
      body: makeBody(1n, 10, 1700000000001),
    },
    {
      client: b,
      level: 0,
      minTXID: 1n,
      maxTXID: 1n,
      body: makeBody(1n, 300),
    },
    // Two files of the same replica, in order
    {
      client: a,
      level: 0,
      minTXID: 2n,
      maxTXID: 2n,
      body: makeBody(2n, 200),
    },
  ];

  const results = await PgReplicaClient.writeLtxFiles(files);

  assert.deepEqual(
    results.map((result) => result.info),
    [
      {
        level: 0,
        minTXID: 1n,
        maxTXID: 1n,
        size: files[0].body.length,
        createdAt: 1700000000001,
      },
      {
        level: 0,
        minTXID: 1n,
        maxTXID: 1n,
        size: files[1].body.length,
        createdAt: 1700000000000,
      },
      {
        level: 0,
        minTXID: 2n,
        maxTXID: 2n,
        size: files[2].body.length,
        createdAt: 1700000000000,
      },
    ],
  );
  assert.deepEqual(await txIDs(a), [1n, 2n]);
  assert.deepEqual(await txIDs(b), [1n]);

  // The bodies, larger than a chunk, read back whole
  assert.deepEqual(new Uint8Array(await read(a, 1n)), files[0].body);
  assert.deepEqual(new Uint8Array(await read(b, 1n)), files[1].body);
  assert.deepEqual(new Uint8Array(await read(a, 2n)), files[2].body);
});

test('writeLtxFiles leaves out the files of a superseded replica, and writes the others', { skip }, async (t) => {
  const { client } = setup(t);
  const prefix = makePrefix();
  const stale = client(prefix, 1n);
  await stale.registerGeneration(1n);
  await client(prefix, 2n).registerGeneration(2n);
  const current = client(makePrefix(), 5n);
  await current.registerGeneration(5n);
  const unfenced = client(makePrefix());

  const results = await PgReplicaClient.writeLtxFiles([
    {
      client: stale,
      level: 0,
      minTXID: 1n,
      maxTXID: 1n,
      body: makeBody(1n, 10),
    },
    {
      client: current,
      level: 0,
      minTXID: 1n,
      maxTXID: 1n,
      body: makeBody(1n, 10),
    },
    {
      client: unfenced,
      level: 0,
      minTXID: 1n,
      maxTXID: 1n,
      body: makeBody(1n, 10),
    },
  ]);

  assert.ok(results[0].error instanceof ErrGenerationSuperseded);
  assert.equal(results[1].error, undefined);
  assert.equal(results[2].error, undefined);
  assert.deepEqual(await txIDs(stale), []);
  assert.deepEqual(await txIDs(current), [1n]);
  assert.deepEqual(await txIDs(unfenced), [1n]);
});

test(
  'writeLtxFiles leaves out a file too short for a header, and the later files of its replica',
  { skip },
  async (t) => {
    const { client } = setup(t);
    const a = client(makePrefix());
    const b = client(makePrefix());

    const results = await PgReplicaClient.writeLtxFiles([
      {
        client: a,
        level: 0,
        minTXID: 1n,
        maxTXID: 1n,
        body: new Uint8Array(3),
      },
      { client: b, level: 0, minTXID: 1n, maxTXID: 1n, body: makeBody(1n, 10) },
      // Written, it would leave the replica with 2 and without 1: a sync would then start at 3
      { client: a, level: 0, minTXID: 2n, maxTXID: 2n, body: makeBody(2n, 10) },
    ]);

    assert.match(String(results[0].error), /too short/);
    assert.equal(results[1].error, undefined);
    assert.match(String(results[2].error), /earlier file/);
    assert.deepEqual(await txIDs(a), []);
    assert.deepEqual(await txIDs(b), [1n]);
  },
);

test('writeLtxFiles writes the files of a replica which come before one which is left out', { skip }, async (t) => {
  const { client } = setup(t);
  const a = client(makePrefix());

  const results = await PgReplicaClient.writeLtxFiles([
    { client: a, level: 0, minTXID: 1n, maxTXID: 1n, body: makeBody(1n, 10) },
    { client: a, level: 0, minTXID: 2n, maxTXID: 2n, body: new Uint8Array(3) },
    { client: a, level: 0, minTXID: 3n, maxTXID: 3n, body: makeBody(3n, 10) },
  ]);

  assert.equal(results[0].error, undefined);
  assert.match(String(results[1].error), /too short/);
  assert.match(String(results[2].error), /earlier file/);
  assert.deepEqual(await txIDs(a), [1n]);
});

test('writeLtxFiles leaves out a file whose header is not one', { skip }, async (t) => {
  const { client } = setup(t);
  const a = client(makePrefix());
  const b = client(makePrefix());
  // Long enough for a header, which it does not start with
  const garbage = new Uint8Array(200).fill(7);

  const results = await PgReplicaClient.writeLtxFiles([
    { client: a, level: 0, minTXID: 1n, maxTXID: 1n, body: garbage },
    { client: b, level: 0, minTXID: 1n, maxTXID: 1n, body: makeBody(1n, 10) },
    { client: a, level: 0, minTXID: 2n, maxTXID: 2n, body: makeBody(2n, 10) },
  ]);

  assert.ok(results[0].error instanceof Error);
  assert.equal(results[1].error, undefined);
  assert.match(String(results[2].error), /earlier file/);
  assert.deepEqual(await txIDs(a), []);
  assert.deepEqual(await txIDs(b), [1n]);
});

test('writeLtxFiles tells that nothing was written when the tables cannot be created', { skip }, async (t) => {
  const { client } = setup(t);
  await client(makePrefix()).init();
  // A connection which is closed before the client creates its tables
  const closed = connectForTest(t);
  await closed.end({ timeout: 1 });
  const a = new PgReplicaClient({ sql: closed, prefix: makePrefix(), tablePrefix });

  await assert.rejects(
    PgReplicaClient.writeLtxFiles([{ client: a, level: 0, minTXID: 1n, maxTXID: 1n, body: makeBody(1n, 10) }]),
    (err: unknown) => err instanceof PgWriteLtxFilesError && err.outcome === 'rolled-back',
  );
});

test('writeLtxFiles writes nothing when a file exists already', { skip }, async (t) => {
  const { client } = setup(t);
  const a = client(makePrefix());
  const b = client(makePrefix());
  await PgReplicaClient.writeLtxFiles([{ client: a, level: 0, minTXID: 1n, maxTXID: 1n, body: makeBody(1n, 10) }]);

  await assert.rejects(
    PgReplicaClient.writeLtxFiles([
      {
        client: b,
        level: 0,
        minTXID: 1n,
        maxTXID: 1n,
        body: makeBody(1n, 10),
      },
      {
        client: a,
        level: 0,
        minTXID: 1n,
        maxTXID: 1n,
        body: makeBody(1n, 10),
      },
    ]),
    (err: unknown) => err instanceof PgWriteLtxFilesError && err.outcome === 'rolled-back',
  );
  assert.deepEqual(await txIDs(b), []);
});

// A connection whose transactions commit, and whose answer to the commit is then lost
function losingTheCommit(sql: Sql): Sql {
  return new Proxy(sql, {
    get(target, property, receiver) {
      if (property === 'begin') {
        return async (...args: unknown[]) => {
          await (target.begin as (...a: unknown[]) => Promise<unknown>)(...args);
          throw new Error('the connection was lost');
        };
      }
      return Reflect.get(target, property, receiver);
    },
  }) as Sql;
}

test(
  'writeLtxFiles tells that it cannot know whether the files were written when its commit fails',
  { skip },
  async (t) => {
    const { sql, client } = setup(t);
    await client(makePrefix()).init();
    const a = new PgReplicaClient({
      sql: losingTheCommit(sql),
      prefix: makePrefix(),
      tablePrefix,
      createTables: false,
    });

    await assert.rejects(
      PgReplicaClient.writeLtxFiles([
        { client: a, level: 0, minTXID: 1n, maxTXID: 1n, body: makeBody(1n, 10) },
        { client: a, level: 0, minTXID: 2n, maxTXID: 2n, body: makeBody(2n, 10) },
      ]),
      (err: unknown) => err instanceof PgWriteLtxFilesError && err.outcome === 'unknown',
    );
    // Here they were written: a caller which writes them again finds them there
    assert.deepEqual(await txIDs(client(a.prefix)), [1n, 2n]);
  },
);

test(
  'writeLtxFiles leaves out the files of a replica which come after one of a superseded client',
  { skip },
  async (t) => {
    const { client } = setup(t);
    const prefix = makePrefix();
    const stale = client(prefix, 1n);
    await stale.registerGeneration(1n);
    const current = client(prefix, 2n);
    await current.registerGeneration(2n);

    // Written, the second would leave the replica with 2 and without 1
    const results = await PgReplicaClient.writeLtxFiles([
      { client: stale, level: 0, minTXID: 1n, maxTXID: 1n, body: makeBody(1n, 10) },
      { client: current, level: 0, minTXID: 2n, maxTXID: 2n, body: makeBody(2n, 10) },
    ]);

    assert.ok(results[0].error instanceof ErrGenerationSuperseded);
    assert.match(String(results[1].error), /earlier file/);
    assert.deepEqual(await txIDs(current), []);
  },
);

test('writeLtxFiles needs clients of the same tables, and takes no files', { skip }, async (t) => {
  const { sql, client } = setup(t);
  const a = client(makePrefix());
  const other = new PgReplicaClient({
    sql,
    prefix: makePrefix(),
    tablePrefix: 'batch_other_ltx',
  });
  const file = (c: PgReplicaClient) => ({
    client: c,
    level: 0,
    minTXID: 1n,
    maxTXID: 1n,
    body: makeBody(1n, 10),
  });

  await assert.rejects(PgReplicaClient.writeLtxFiles([file(a), file(other)]), /same connection/);
  assert.deepEqual(await PgReplicaClient.writeLtxFiles([]), []);
});
