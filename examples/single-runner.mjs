// Run a nightly job on many machines, but let only one of them do it at a time.
//
//   node examples/single-runner.mjs
//
// Every machine runs this script. The first to lock "nightly-report" does the work while
// its heartbeats keep the lock; the others see the lock is held and exit. If the worker
// crashes, its lock expires after the lease and the next run anywhere can take over.
//
// Uses your usual AWS credentials and region. To try it without AWS, run `moto_server`
// and set AWS_ENDPOINT_URL=http://127.0.0.1:5000.
import { hostname } from "node:os";
import { DynamoDBClient } from "@aws-sdk/client-dynamodb";
import { DynamoDBLockClient } from "@abdulmoueed6alvi/dynamolock";

const ddb = new DynamoDBClient({ endpoint: process.env.AWS_ENDPOINT_URL });
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

const locks = new DynamoDBLockClient({ client: ddb, tableName: "locks", ownerName: hostname(), leaseDuration: 10_000 });
if (!(await locks.lockTableExists())) await DynamoDBLockClient.createLockTable(ddb, "locks", { wait: true });

try {
  const lock = await locks.tryAcquireLock("nightly-report", { skipBlockingWait: true });
  if (lock === undefined) {
    const holder = await locks.getLock("nightly-report");
    console.log(`another machine (${holder?.ownerName ?? "unknown"}) is running the job`);
  } else {
    for (let step = 1; step <= 3; step++) {
      console.log(`working, step ${step} of 3`);
      await sleep(2000);
    }
    await lock.release();
    console.log("done, lock released");
  }
} finally {
  await locks.close();
}
