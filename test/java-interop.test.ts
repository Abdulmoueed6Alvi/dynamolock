// Node.js and AWS's Java lock client share locks in the same table.
//
// These tests run test/java/LockTool.java (built around com.amazonaws:dynamodb-lock-client
// 1.3.0) against the same DynamoDB endpoint. They need Java and Maven, and are skipped
// otherwise; set DYNAMOLOCK_REQUIRE_JAVA=1 to make a missing setup a failure (CI does).
import { execFileSync, spawn, type ChildProcessWithoutNullStreams } from "node:child_process";
import { existsSync, mkdirSync, readFileSync } from "node:fs";
import { createInterface, type Interface } from "node:readline";
import { delimiter, join } from "node:path";
import { afterEach, beforeAll, describe, expect, it } from "vitest";
import { DynamoDBLockClient } from "../src/index.js";
import { client, db, item, newTable } from "./helpers.js";

const JAVA_DIR = join(import.meta.dirname, "java");
const has = (cmd: string) => {
  try {
    execFileSync(process.platform === "win32" ? "where" : "which", [cmd], { stdio: "ignore" });
    return true;
  } catch {
    return false;
  }
};
const available = has("java") && has("javac") && has("mvn");
if (!available && process.env.DYNAMOLOCK_REQUIRE_JAVA) {
  throw new Error("Java, javac and Maven are required for the Java interop tests");
}

const LEASE = 2000;
const HEARTBEAT = 500;

function buildJava(): string {
  const classpathFile = join(JAVA_DIR, "classpath.txt");
  if (!existsSync(classpathFile)) {
    execFileSync("mvn", ["-q", "-B", "dependency:build-classpath", "-Dmdep.outputFile=classpath.txt"], {
      cwd: JAVA_DIR,
      stdio: "inherit",
    });
  }
  const classpath = readFileSync(classpathFile, "utf8").trim();
  const build = join(JAVA_DIR, "build");
  if (!existsSync(join(build, "LockTool.class"))) {
    mkdirSync(build, { recursive: true });
    execFileSync("javac", ["-d", build, "-cp", classpath, join(JAVA_DIR, "src/main/java/LockTool.java")], {
      stdio: "inherit",
    });
  }
  return classpath + delimiter + build;
}

class JavaClient {
  readonly proc: ChildProcessWithoutNullStreams;
  readonly #lines: Interface;
  readonly #queue: string[] = [];
  readonly #waiting: ((line: string) => void)[] = [];

  constructor(classpath: string, table: string, owner: string) {
    this.proc = spawn("java", [
      "-cp",
      classpath,
      "LockTool",
      process.env.DYNAMODB_ENDPOINT!,
      table,
      owner,
      String(LEASE),
      String(HEARTBEAT),
    ]);
    this.proc.stderr.resume();
    this.#lines = createInterface({ input: this.proc.stdout });
    this.#lines.on("line", (line) => {
      const waiter = this.#waiting.shift();
      if (waiter) waiter(line);
      else this.#queue.push(line);
    });
  }

  async call(command: string): Promise<Record<string, unknown>> {
    this.proc.stdin.write(command + "\n");
    const line =
      this.#queue.shift() ??
      (await new Promise<string>((resolve, reject) => {
        this.#waiting.push(resolve);
        this.proc.once("exit", () => reject(new Error("the Java lock tool exited")));
      }));
    return JSON.parse(line) as Record<string, unknown>;
  }

  kill(): void {
    this.proc.kill("SIGKILL");
  }

  async close(): Promise<void> {
    if (this.proc.exitCode !== null || this.proc.killed) return;
    await this.call("quit");
  }
}

describe.skipIf(!available)("interop with the Java DynamoDB Lock Client", () => {
  let classpath = "";
  const javas: JavaClient[] = [];
  const java = (table: string, owner: string) => {
    const j = new JavaClient(classpath, table, owner);
    javas.push(j);
    return j;
  };
  const node = (table: string, options: { createHeartbeatBackgroundThread?: boolean } = {}) =>
    client(table, "node-owner", { leaseDuration: LEASE, heartbeatPeriod: HEARTBEAT, ...options });

  beforeAll(() => {
    classpath = buildJava();
  }, 600_000);

  afterEach(async () => {
    await Promise.all(javas.splice(0).map((j) => j.close().catch(() => j.kill())));
  });

  it("a lock held by Java blocks Node.js until Java releases it", async () => {
    const table = await newTable();
    const j = java(table, "java-owner");
    const n = node(table);
    expect((await j.call("acquire job 0 from-java")).ok).toBe(true);
    const start = performance.now();
    expect(await n.tryAcquireLock("job", { additionalTimeToWaitForLock: 500, refreshPeriod: 100 })).toBeUndefined();
    // Node.js watched the lock for a full lease while Java heartbeated it.
    expect(performance.now() - start).toBeGreaterThanOrEqual(LEASE);
    const seen = await n.getLock("job");
    expect(seen?.ownerName).toBe("java-owner");
    expect(new TextDecoder().decode(seen?.data)).toBe("from-java");
    expect((await j.call("release job")).ok).toBe(true);
    expect((await n.acquireLock("job", { additionalTimeToWaitForLock: 0 })).ownerName).toBe("node-owner");
  });

  it("a lock held by Node.js blocks Java until Node.js releases it", async () => {
    const table = await newTable();
    const j = java(table, "java-owner");
    const n = node(table);
    const lock = await n.acquireLock("job", { data: new TextEncoder().encode("from-node") });
    const got = await j.call("get job");
    expect(got).toMatchObject({ present: true, owner: "node-owner", data: Buffer.from("from-node").toString("base64") });
    const start = performance.now();
    expect((await j.call("acquire job 500")).ok).toBe(false);
    expect(performance.now() - start).toBeGreaterThanOrEqual(LEASE); // Node.js heartbeats kept it
    expect(await n.releaseLock(lock)).toBe(true);
    expect((await j.call("acquire job 0")).ok).toBe(true);
    expect(n.hasLock("job")).toBe(false);
  });

  it("Java takes over from a crashed Node.js owner", async () => {
    const table = await newTable();
    const j = java(table, "java-owner");
    const crashed = node(table, { createHeartbeatBackgroundThread: false });
    const old = await crashed.acquireLock("job"); // never heartbeated or released
    const start = performance.now();
    expect((await j.call(`acquire job ${LEASE}`)).ok).toBe(true);
    expect(performance.now() - start).toBeGreaterThanOrEqual(LEASE);
    expect(await crashed.releaseLock(old)).toBe(false);
  });

  it("Node.js takes over from a crashed Java owner", async () => {
    const table = await newTable();
    const doomed = java(table, "doomed-java");
    expect((await doomed.call("acquire job 0")).ok).toBe(true);
    doomed.kill();
    const n = node(table);
    const start = performance.now();
    const lock = await n.acquireLock("job", { refreshPeriod: 100 });
    expect(lock.ownerName).toBe("node-owner");
    expect(performance.now() - start).toBeGreaterThanOrEqual(LEASE);
  });

  it("writes the same item layout", async () => {
    const table = await newTable();
    const j = java(table, "java-owner");
    expect((await j.call("acquire j 0 x")).ok).toBe(true);
    const n = new DynamoDBLockClient({ client: db, tableName: table, ownerName: "node-owner", leaseDuration: LEASE, heartbeatPeriod: HEARTBEAT });
    try {
      await n.acquireLock("n", { data: new TextEncoder().encode("x") });
      const javaItem = (await item(table, "j"))!;
      const nodeItem = (await item(table, "n"))!;
      const shape = (it: Record<string, object>) =>
        Object.fromEntries(Object.entries(it).map(([k, v]) => [k, Object.keys(v)]));
      expect(shape(nodeItem)).toEqual(shape(javaItem));
    } finally {
      await n.close();
    }
  });
});
