// Compile-only check that the README's snippets type-check (not run).
import { DynamoDBClient } from "@aws-sdk/client-dynamodb";
import { DynamoDBLockClient } from "../src/index.js";

export async function readme(): Promise<void> {
  const ddb = new DynamoDBClient({});
  await DynamoDBLockClient.createLockTable(ddb, "locks", { wait: true });
  const locks = new DynamoDBLockClient({ client: ddb, tableName: "locks", leaseDuration: 20_000, heartbeatPeriod: 5_000 });
  const lock = await locks.acquireLock("invoice-42", { data: new TextEncoder().encode("worker-7") });
  await lock.release();
  {
    await using held = await locks.acquireLock("invoice-42");
    void held;
  }
  const maybe = await locks.tryAcquireLock("job", { skipBlockingWait: true });
  void maybe;
  await locks.acquireLock("job", { additionalTimeToWaitForLock: 30_000, refreshPeriod: 1_000 });
  const current = await locks.getLock("job");
  console.log(current?.ownerName, current?.data, current?.isReleased());
  const kept = await locks.acquireLock("job", { deleteLockOnRelease: false });
  await locks.releaseLock(kept, { data: new TextEncoder().encode("last run finished at 03:00") });
  const tenantLocks = new DynamoDBLockClient({ client: ddb, tableName: "locks", sortKeyName: "sortKey" });
  await tenantLocks.acquireLock("tenant-1", { sortKey: "report" });
  for await (const l of locks.getAllLocksFromDynamoDB()) console.log(l.partitionKey, l.ownerName);
  await locks.acquireLock("job", {
    safeTimeWithoutHeartbeat: 15_000,
    sessionMonitorCallback: () => console.warn("lock may be lost, stop writing"),
  });
  await locks.close();
}
