import { fencingSuite } from '../../sqlite-js-stream/test/helpers/fencing-suite.ts';

import { S3ReplicaClient } from '../src/index.ts';
import { MemoryS3 } from './helpers/memory-s3.ts';

let seq = 0;

// The suite of the fenced writes, with every file under its plain name and written with a condition
fencingSuite('s3, plain names', () => {
  const s3 = new MemoryS3();
  return {
    prefix: () => `db-${seq++}`,
    client: (prefix, generation) =>
      new S3ReplicaClient({ bucket: 'b', prefix, client: s3, generation, generationInKey: false }),
  };
});
