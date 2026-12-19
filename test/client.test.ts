import { DescribeTableCommand, UpdateItemCommand, type DynamoDBClient } from "@aws-sdk/client-dynamodb";
import { describe, expect, it } from "vitest";
import {
  DynamoDBLockClient,
  LockCurrentlyUnavailableError,
  LockItem,
  LockNotGrantedError,
  LockTableDoesNotExistError,
  SessionMonitorNotSetError,
} from "../src/index.js";
import { bytes, client, db, item, newTable, sleep, text } from "./helpers.js";

describe("table helpers", () => {
  it("creates and checks the lock table", async () => {
    const name = `locks-helpers-${Date.now()}`;
    const c = client(name, "x", { createHeartbeatBackgroundThread: false });
    expect(await c.lockTableExists()).toBe(false);
    await expect(c.assertLockTableExists()).rejects.toBeInstanceOf(LockTableDoesNotExistError);
    await DynamoDBLockClient.createLockTable(db, name, { readCapacity: 1, writeCapacity: 1, wait: true });
    expect(await c.lockTableExists()).toBe(true);
    await c.assertLockTableExists();
    const desc = await db.send(new DescribeTableCommand({ TableName: name }));
    expect(desc.Table?.KeySchema).toEqual([{ AttributeName: "key", KeyType: "HASH" }]);
    await expect(DynamoDBLockClient.createLockTable(db, "x", { readCapacity: 1 })).rejects.toBeInstanceOf(TypeError);
  });
});

describe("DynamoDBLockClient", () => {
  it("stores the same item layout as the Java client", async () => {
    const table = await newTable();
    const a = client(table, "owner-a");
    const lock = await a.acquireLock("job", {
      data: new Uint8Array([0, 1]),
      additionalAttributes: { extra: { N: "7" } },
    });
    const stored = await item(table, "job");
    expect(stored).toEqual({
      key: { S: "job" },
      ownerName: { S: "owner-a" },
      leaseDuration: { S: "1000" },
      recordVersionNumber: { S: lock.recordVersionNumber },
      data: { B: new Uint8Array([0, 1]) },
      extra: { N: "7" },
    });
  });

  it("acquires, releases and reacquires", async () => {
    const table = await newTable();
    const a = client(table, "a");
    const b = client(table, "b");
    const lock = await a.acquireLock("job");
    expect(a.hasLock("job")).toBe(true);
    expect(b.hasLock("job")).toBe(false);
    expect(await b.tryAcquireLock("job", { additionalTimeToWaitForLock: 100, refreshPeriod: 50 })).toBeUndefined();
    expect(await a.releaseLock(lock)).toBe(true);
    expect(lock.isReleased() && lock.isExpired()).toBe(true);
    expect(await item(table, "job")).toBeUndefined(); // deleted on release by default
    expect((await b.acquireLock("job")).ownerName).toBe("b");
  });

  it("keeps the lock while heartbeats go through", async () => {
    const table = await newTable();
    const a = client(table, "a", { leaseDuration: 600, heartbeatPeriod: 100 });
    const b = client(table, "b", { leaseDuration: 600, heartbeatPeriod: 100 });
    await a.acquireLock("job");
    const start = performance.now();
    await expect(b.acquireLock("job", { additionalTimeToWaitForLock: 600, refreshPeriod: 50 })).rejects.toBeInstanceOf(
      LockNotGrantedError,
    );
    // b waited a lease period plus the extra time, and a kept heartbeating throughout.
    expect(performance.now() - start).toBeGreaterThanOrEqual(1100);
    expect(a.hasLock("job")).toBe(true);
  });

  it("takes over an expired lock", async () => {
    const table = await newTable();
    const crashed = client(table, "crashed", {
      leaseDuration: 400,
      heartbeatPeriod: 100,
      createHeartbeatBackgroundThread: false,
    });
    const b = client(table, "b");
    const old = await crashed.acquireLock("job");
    const start = performance.now();
    const lock = await b.acquireLock("job", { refreshPeriod: 50 });
    expect(lock.ownerName).toBe("b");
    expect(performance.now() - start).toBeGreaterThanOrEqual(400);
    // The crashed owner can no longer heartbeat or release it.
    await expect(crashed.sendHeartbeat(old)).rejects.toBeInstanceOf(LockNotGrantedError);
    expect(await crashed.releaseLock(old)).toBe(false);
    expect(b.hasLock("job")).toBe(true);
  });

  it("refuses a release by someone else", async () => {
    const table = await newTable();
    const a = client(table, "a");
    const b = client(table, "b");
    const lock = await a.acquireLock("job");
    expect(await b.releaseLock(lock)).toBe(false);
    expect(a.hasLock("job")).toBe(true);
  });

  it("keeps the data of a released lock", async () => {
    const table = await newTable();
    const a = client(table, "a");
    const b = client(table, "b");
    const lock = await a.acquireLock("job", { data: bytes("v1"), deleteLockOnRelease: false });
    expect(await a.releaseLock(lock, { data: bytes("v2") })).toBe(true);
    expect((await item(table, "job"))?.isReleased).toEqual({ S: "1" });
    expect(await a.getLock("job")).toBeUndefined(); // released locks read as free
    const lockB = await b.acquireLock("job", { replaceData: false, deleteLockOnRelease: false });
    expect(text(lockB.data)).toBe("v2");
    expect((await item(table, "job"))?.isReleased).toBeUndefined();
  });

  it("acquires released locks consistently", async () => {
    const table = await newTable();
    const a = client(table, "a");
    const b = client(table, "b");
    await a.releaseLock(await a.acquireLock("job", { deleteLockOnRelease: false }));
    const lock = await b.acquireLock("job", { acquireReleasedLocksConsistently: true });
    expect(lock.ownerName).toBe("b");
  });

  it("keeps other attributes with updateExistingLockRecord", async () => {
    const table = await newTable();
    const a = client(table, "a");
    const b = client(table, "b");
    await a.releaseLock(await a.acquireLock("job", { deleteLockOnRelease: false }));
    await db.send(
      new UpdateItemCommand({
        TableName: table,
        Key: { key: { S: "job" } },
        UpdateExpression: "SET mine = :m",
        ExpressionAttributeValues: { ":m": { S: "keep me" } },
      }),
    );
    await b.acquireLock("job", { updateExistingLockRecord: true });
    const stored = await item(table, "job");
    expect(stored?.mine).toEqual({ S: "keep me" });
    expect(stored?.ownerName).toEqual({ S: "b" });
    expect(stored?.isReleased).toBeUndefined();
    await b.acquireLock("new", { updateExistingLockRecord: true }); // a brand new lock through UpdateItem
    expect((await item(table, "new"))?.ownerName).toEqual({ S: "b" });
  });

  it("fails with acquireOnlyIfLockAlreadyExists when there is no item", async () => {
    const table = await newTable();
    const a = client(table, "a");
    await expect(
      a.acquireLock("missing", { acquireOnlyIfLockAlreadyExists: true, additionalTimeToWaitForLock: 0 }),
    ).rejects.toBeInstanceOf(LockNotGrantedError);
  });

  it("does not wait with skipBlockingWait", async () => {
    const table = await newTable();
    const a = client(table, "a", { leaseDuration: 400, heartbeatPeriod: 100, createHeartbeatBackgroundThread: false });
    const b = client(table, "b");
    await a.acquireLock("job");
    await expect(b.acquireLock("job", { skipBlockingWait: true })).rejects.toBeInstanceOf(
      LockCurrentlyUnavailableError,
    );
    await sleep(500);
    // b saw the same version a lease ago, so it knows the lock expired.
    expect((await b.acquireLock("job", { skipBlockingWait: true })).ownerName).toBe("b");
  });

  it("is reentrant when asked", async () => {
    const table = await newTable();
    const a = client(table, "a");
    const lock = await a.acquireLock("job");
    expect(await a.acquireLock("job", { reentrant: true })).toBe(lock);
    await expect(a.acquireLock("job", { additionalTimeToWaitForLock: 0, refreshPeriod: 50 })).rejects.toBeInstanceOf(
      LockNotGrantedError,
    );
  });

  it("sends heartbeats with data and lease", async () => {
    const table = await newTable();
    const a = client(table, "a", { createHeartbeatBackgroundThread: false });
    const lock = await a.acquireLock("job", { data: bytes("x") });
    const rvn = lock.recordVersionNumber;
    await a.sendHeartbeat(lock, { data: bytes("y"), leaseDurationToEnsure: 5000 });
    expect(lock.recordVersionNumber).not.toBe(rvn);
    expect(text(lock.data)).toBe("y");
    expect(lock.leaseDuration).toBe(5000);
    expect((await item(table, "job"))?.leaseDuration).toEqual({ S: "5000" });
    await a.sendHeartbeat(lock, { deleteData: true });
    expect(lock.data).toBeUndefined();
    expect((await item(table, "job"))?.data).toBeUndefined();
    await expect(a.sendHeartbeat(lock, { data: bytes("z"), deleteData: true })).rejects.toBeInstanceOf(TypeError);
    await lock.ensure(100); // plenty of lease left: no heartbeat
    await a.releaseLock(lock);
    await expect(a.sendHeartbeat(lock)).rejects.toBeInstanceOf(LockNotGrantedError);
    await expect(lock.ensure(1000)).rejects.toBeInstanceOf(LockNotGrantedError);
  });

  it("holds the lock on 503 only when asked", async () => {
    const table = await newTable();
    const unavailable = () =>
      Object.assign(new Error("Service Unavailable"), {
        name: "ServiceUnavailable",
        $metadata: { httpStatusCode: 503 },
      });
    let fail = false;
    const flaky = {
      send: (command: unknown) => {
        if (fail && command instanceof UpdateItemCommand) {
          fail = false;
          return Promise.reject(unavailable());
        }
        return db.send(command as never);
      },
    } as unknown as DynamoDBClient;
    const a = client(table, "a", {
      client: flaky,
      createHeartbeatBackgroundThread: false,
      holdLockOnServiceUnavailable: true,
    });
    const lock = await a.acquireLock("job");
    const before = lock.lookupTime;
    await sleep(10);
    fail = true;
    await a.sendHeartbeat(lock);
    expect(lock.lookupTime).toBeGreaterThanOrEqual(before);
    expect(a.hasLock("job")).toBe(true);
    const b = client(table, "b", { client: flaky, createHeartbeatBackgroundThread: false });
    const lockB = await b.acquireLock("other");
    fail = true;
    await expect(b.sendHeartbeat(lockB)).rejects.toMatchObject({ name: "ServiceUnavailable" });
  });

  it("works with sort keys", async () => {
    const table = await newTable({ partitionKeyName: "pk", sortKeyName: "sk" });
    const opts = { partitionKeyName: "pk", sortKeyName: "sk" };
    const a = client(table, "a", opts);
    const b = client(table, "b", opts);
    const l1 = await a.acquireLock("tenant", { sortKey: "r1" });
    await a.acquireLock("tenant", { sortKey: "r2", data: bytes("d") });
    expect(await b.tryAcquireLock("tenant", { sortKey: "r1", additionalTimeToWaitForLock: 0 })).toBeUndefined();
    expect((await b.acquireLock("tenant", { sortKey: "r3" })).ownerName).toBe("b");
    const owners: Record<string, string> = {};
    for await (const lk of a.getLocksByPartitionKey("tenant")) owners[lk.sortKey!] = lk.ownerName;
    expect(owners).toEqual({ r1: "a", r2: "a", r3: "b" });
    expect(await a.releaseLock(l1)).toBe(true);
    expect((await b.acquireLock("tenant", { sortKey: "r1" })).ownerName).toBe("b");
    await expect(a.acquireLock("tenant")).rejects.toBeInstanceOf(TypeError);
  });

  it("pages through the whole table", async () => {
    const table = await newTable();
    const a = client(table, "a", { createHeartbeatBackgroundThread: false, leaseDuration: 60_000 });
    const big = new Uint8Array(50_000).fill(120); // big items force several scan pages
    for (let i = 0; i < 30; i++) await a.acquireLock(`k${i}`, { data: big });
    const found: string[] = [];
    for await (const lk of a.getAllLocksFromDynamoDB()) found.push(lk.partitionKey);
    expect(found.sort()).toEqual(Array.from({ length: 30 }, (_, i) => `k${i}`).sort());
  });

  it("calls the session monitor when heartbeats stop", async () => {
    const table = await newTable();
    let fired = 0;
    const a = client(table, "a", { leaseDuration: 1000, heartbeatPeriod: 100, createHeartbeatBackgroundThread: false });
    const lock = await a.acquireLock("job", { safeTimeWithoutHeartbeat: 300, sessionMonitorCallback: () => fired++ });
    expect(lock.amIAboutToExpire()).toBe(false);
    await sleep(500);
    expect(fired).toBe(1);
    expect(lock.amIAboutToExpire()).toBe(true);
    await expect(a.acquireLock("x", { safeTimeWithoutHeartbeat: 50, sessionMonitorCallback: () => 0 })).rejects.toBeInstanceOf(
      RangeError,
    );
    await expect(
      a.acquireLock("x", { safeTimeWithoutHeartbeat: 2000, sessionMonitorCallback: () => 0 }),
    ).rejects.toBeInstanceOf(RangeError);
    const plain = await a.acquireLock("plain");
    expect(() => plain.amIAboutToExpire()).toThrow(SessionMonitorNotSetError);
  });

  it("stops the session monitor on release", async () => {
    const table = await newTable();
    let fired = 0;
    const a = client(table, "a", { leaseDuration: 1000, heartbeatPeriod: 100, createHeartbeatBackgroundThread: false });
    const lock = await a.acquireLock("job", { safeTimeWithoutHeartbeat: 300, sessionMonitorCallback: () => fired++ });
    await a.releaseLock(lock);
    await sleep(500);
    expect(fired).toBe(0);
  });

  it("keeps the session monitor quiet while heartbeats go through", async () => {
    const table = await newTable();
    let fired = 0;
    const a = client(table, "a", { leaseDuration: 1000, heartbeatPeriod: 100 });
    await a.acquireLock("job", { safeTimeWithoutHeartbeat: 300, sessionMonitorCallback: () => fired++ });
    await sleep(800);
    expect(fired).toBe(0);
  });

  it("releases with await using", async () => {
    const table = await newTable();
    const c = new DynamoDBLockClient({ client: db, tableName: table, ownerName: "a", leaseDuration: 1000, heartbeatPeriod: 200 });
    let kept: LockItem | undefined;
    {
      await using lock = await c.acquireLock("job");
      kept = lock;
      expect(lock).toBeInstanceOf(LockItem);
      expect(c.hasLock("job")).toBe(true);
    }
    expect(kept.isReleased()).toBe(true);
    expect(await item(table, "job")).toBeUndefined();
    await c.acquireLock("left-open");
    await c.close();
    expect(await item(table, "left-open")).toBeUndefined(); // close() released it
  });

  it("rejects invalid arguments", async () => {
    const table = await newTable();
    expect(() => new DynamoDBLockClient({ client: db, tableName: table, leaseDuration: 1000, heartbeatPeriod: 600 })).toThrow(
      RangeError,
    );
    const c = client(table, "x", { createHeartbeatBackgroundThread: false, ownerName: undefined });
    await expect(c.acquireLock("job", { additionalAttributes: { ownerName: { S: "me" } } })).rejects.toBeInstanceOf(
      TypeError,
    );
    await expect(c.acquireLock("job", { sortKey: "x" })).rejects.toBeInstanceOf(TypeError);
    expect(c.ownerName.length).toBeGreaterThan(36); // default owner name: host name + UUID
  });

  it("lets exactly one of many racing clients win", async () => {
    const table = await newTable();
    const owners = Array.from({ length: 8 }, (_, i) => client(table, `c${i}`));
    const results = await Promise.all(
      owners.map((c) => c.tryAcquireLock("race", { additionalTimeToWaitForLock: 0, refreshPeriod: 50 })),
    );
    expect(results.filter((r) => r !== undefined)).toHaveLength(1);
  });
});
