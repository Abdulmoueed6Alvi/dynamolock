/**
 * Distributed locks on DynamoDB, compatible with AWS's Java DynamoDB Lock Client.
 *
 * Node.js and Java services can lock the same items in the same table: the attribute
 * names, lease and heartbeat protocol are the Java client's.
 */
export {
  DynamoDBLockClient,
  type DynamoDBLockClientOptions,
  type AcquireLockOptions,
  type ReleaseLockOptions,
  type SendHeartbeatOptions,
  type CreateLockTableOptions,
  type Logger,
} from "./client.js";
export { LockItem } from "./lock-item.js";
export {
  LockClientError,
  LockNotGrantedError,
  LockCurrentlyUnavailableError,
  LockTableDoesNotExistError,
  SessionMonitorNotSetError,
} from "./errors.js";
