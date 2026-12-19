# Changelog

All notable changes to this project are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and versions follow
[Semantic Versioning](https://semver.org/).

## [0.1.0] - 2026-12-19

### Added

- `DynamoDBLockClient`: a TypeScript port of AWS's Java `AmazonDynamoDBLockClient` 1.3.0
  for the AWS SDK for JavaScript v3. It uses the same table layout, attribute names,
  leases and heartbeats, so Node.js, Java (and Python with pydynamolock) services can
  lock the same items in one table.
- Every Java acquire option: blocking wait and refresh period, sort keys, lock data,
  `replaceData`, `acquireOnlyIfLockAlreadyExists`, `updateExistingLockRecord`,
  `acquireReleasedLocksConsistently`, `skipBlockingWait`, `reentrant`, additional
  attributes and session monitors.
- `tryAcquireLock`, `hasLock`, `releaseLock`, `releaseAllLocks`, `getLock`,
  `getAllLocksFromDynamoDB` and `getLocksByPartitionKey` (async iterators),
  `sendHeartbeat`, `createLockTable`, `lockTableExists`.
- A background heartbeat loop, `holdLockOnServiceUnavailable`, and `await using`
  support for clients and locks.
- ESM and CommonJS builds with type declarations.
- Tests against a DynamoDB server (moto), and tests that run the real Java client
  side by side with this one.
