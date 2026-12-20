# dynamolock

On npm as [`@abdulmoueed6alvi/dynamolock`](https://www.npmjs.com/package/@abdulmoueed6alvi/dynamolock).

Distributed locks on Amazon DynamoDB for Node.js, **compatible with AWS's Java
[DynamoDB Lock Client](https://github.com/awslabs/amazon-dynamodb-lock-client)**.
Built on the AWS SDK for JavaScript v3, written in TypeScript.

Node.js and Java services can lock the same items in the same table. dynamolock writes
the same attributes (`key`, `ownerName`, `leaseDuration`, `recordVersionNumber`, `data`,
`isReleased`) and follows the same lease and heartbeat rules, so a lock taken by one side
blocks the other, and either side takes over a lock whose owner crashed. The test suite
checks this by running the real Java client next to this one. Python services can join
too with [pydynamolock](https://pypi.org/project/pydynamolock/).

It is a port of version 1.3.0 of the Java client, with all of its options. It is not an
official AWS library and is not affiliated with Amazon.

## Install

```bash
npm install @abdulmoueed6alvi/dynamolock @aws-sdk/client-dynamodb
```

Node.js 20 or newer. Works with `import` and `require`.

## Quick start

```ts
import { DynamoDBClient } from "@aws-sdk/client-dynamodb";
import { DynamoDBLockClient } from "@abdulmoueed6alvi/dynamolock";

const ddb = new DynamoDBClient({});
await DynamoDBLockClient.createLockTable(ddb, "locks", { wait: true }); // once; on-demand billing

const locks = new DynamoDBLockClient({ client: ddb, tableName: "locks", leaseDuration: 20_000, heartbeatPeriod: 5_000 });

const lock = await locks.acquireLock("invoice-42", { data: new TextEncoder().encode("worker-7") });
try {
  // only one process in the world runs this at a time
} finally {
  await lock.release();
}

await locks.close();
```

With TypeScript 5.2+ or a runtime that supports it, `await using` releases for you:

```ts
await using lock = await locks.acquireLock("invoice-42");
```

`acquireLock` waits while someone else holds the lock. A background loop sends a
heartbeat every `heartbeatPeriod` milliseconds, so you keep the lock while your process
is alive. If it dies, the lock is free once its lease (`leaseDuration`) has passed
without a heartbeat. All durations are in milliseconds.

## How it works

Each lock is one item, keyed by the partition key (and sort key if your table has one).
Acquiring writes the item with a new random `recordVersionNumber`, using a condition so
that only one writer wins. A waiting client reads the item, and if its
`recordVersionNumber` has not changed for a full lease, the owner has stopped sending
heartbeats and the lock can be taken. Every heartbeat writes a new version number, again
conditionally, so a client that lost its lock finds out the next time it tries.

This is the Java client's protocol, field for field. `leaseDuration` is stored in
milliseconds, as Java does.

## Common tasks

```ts
// Don't wait: get undefined at once if someone else holds it
const lock = await locks.tryAcquireLock("job", { skipBlockingWait: true });

// Wait for it: one lease (to see whether the owner is still alive) plus 30 seconds
await locks.acquireLock("job", { additionalTimeToWaitForLock: 30_000, refreshPeriod: 1_000 });

// Who holds it, and what data did they leave?
const current = await locks.getLock("job");
console.log(current?.ownerName, current?.data, current?.isReleased());

// Keep the item (and its data) on release instead of deleting it
const kept = await locks.acquireLock("job", { deleteLockOnRelease: false });
await locks.releaseLock(kept, { data: new TextEncoder().encode("last run finished at 03:00") });

// Tables with a sort key
const tenantLocks = new DynamoDBLockClient({ client: ddb, tableName: "locks", sortKeyName: "sortKey" });
await tenantLocks.acquireLock("tenant-1", { sortKey: "report" });

// List locks
for await (const l of locks.getAllLocksFromDynamoDB()) console.log(l.partitionKey, l.ownerName);

// Run something if the heartbeats stop getting through
await locks.acquireLock("job", {
  safeTimeWithoutHeartbeat: 15_000,
  sessionMonitorCallback: () => console.warn("lock may be lost, stop writing"),
});
```

Without the background loop (`createHeartbeatBackgroundThread: false`) you call
`locks.sendHeartbeat(lock)` yourself. `sendHeartbeat` can also change the lock's data or
extend its lease for one call. Pass `logger: console` to see what the client does.

## Options

| Java | dynamolock |
| --- | --- |
| `withPartitionKeyName`, `withSortKeyName` | `partitionKeyName`, `sortKeyName` |
| `withOwnerName` | `ownerName` |
| `withLeaseDuration`, `withHeartbeatPeriod` | `leaseDuration`, `heartbeatPeriod` (milliseconds) |
| `withCreateHeartbeatBackgroundThread` | `createHeartbeatBackgroundThread` |
| `withHoldLockOnServiceUnavailable` | `holdLockOnServiceUnavailable` |
| `AcquireLockOptions` builder | options of `acquireLock` |
| `ReleaseLockOptions`, `SendHeartbeatOptions` | options of `releaseLock`, `sendHeartbeat` |
| `getLock`, `getAllLocksFromDynamoDB`, `getLocksByPartitionKey` | the same names (async iterators) |
| `LockNotGrantedException`, `LockCurrentlyUnavailableException` | `LockNotGrantedError`, `LockCurrentlyUnavailableError` |

`acquireLock` accepts `sortKey`, `data`, `replaceData`, `deleteLockOnRelease`,
`acquireOnlyIfLockAlreadyExists`, `refreshPeriod`, `additionalTimeToWaitForLock`,
`additionalAttributes`, `updateExistingLockRecord`, `acquireReleasedLocksConsistently`,
`skipBlockingWait`, `reentrant`, `safeTimeWithoutHeartbeat` and `sessionMonitorCallback`,
with the same meaning as in Java.

## Things to know

- A lock is a lease, not a guarantee. If your process stalls for longer than the lease
  (a blocked event loop, a frozen VM), another process can take the lock. Keep
  `heartbeatPeriod` well under `leaseDuration`, don't block the event loop while holding a
  lock, and use a session monitor or fencing (for example the record version number)
  where double work would hurt.
- Clocks are not compared across machines. Each client measures time since it last saw
  the item change, like the Java client.
- Use the same `leaseDuration` on every client that shares a table.
- The heartbeat timer does not keep the process alive on its own; call `close()` when done.

## Development

```bash
npm install
pip install "moto[server]"   # a local DynamoDB for the tests
npm test
npm run typecheck && npm run build
```

The Java compatibility tests in `test/java-interop.test.ts` run when Java 11+ and Maven
are installed; they are skipped otherwise. Set `DYNAMOLOCK_REQUIRE_JAVA=1` to make them
required, as CI does. Set `DYNAMODB_ENDPOINT` to test against another server, such as
DynamoDB Local.

## License

Apache License 2.0. See [LICENSE](LICENSE) and [NOTICE](NOTICE).
Copyright 2026 Abdul Moueed Alvi. Port of the DynamoDB Lock Client,
Copyright 2013 - 2017 Amazon.com, Inc. or its affiliates.
