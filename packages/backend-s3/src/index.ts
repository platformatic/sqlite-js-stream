/**
 * @platformatic/sqlite-js-stream-s3 — Amazon S3 upload strategy.
 *
 * Importing this module registers the `s3` scheme with the core's replica URL
 * factory, so `newReplicaClientFromURL('s3://bucket/prefix')` resolves after
 * this addon is loaded.
 */

export {
  S3ReplicaClient,
  SMALL_OBJECT_LIMIT,
  MAX_SMALL_OBJECT_LIMIT,
  SMALL_UPLOAD_MAX_FILE_SIZE,
  newReplicaClientFromURL,
  isFenced,
  GenerationMetadataKey,
  GenerationObjectName,
  ReplicaClientType,
  type GenerationFence,
  type GenerationState,
  type S3ClientLike,
  type S3DeletePrefixOptions,
  type S3ReplicaClientOptions,
  type SmallUploadsOptions,
  type S3WriteLtxFile,
  type S3WriteLtxFileResult,
  type S3WriteLtxFilesOptions,
} from './replica-client.ts';

export type { DirectRequestsOptions } from './direct.ts';
export { S3Leaser } from './leaser.ts';

import { registerReplicaClientFactory } from '@platformatic/sqlite-js-stream';
import { newReplicaClientFromURL } from './replica-client.ts';

// Register the 's3' URL scheme when the addon is imported.
registerReplicaClientFactory('s3', newReplicaClientFromURL);
