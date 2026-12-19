// Starts a moto DynamoDB server for the tests (pip install "moto[server]").
// Set DYNAMODB_ENDPOINT to use another server instead, such as DynamoDB Local.
import { spawn, type ChildProcess } from "node:child_process";
import { createServer } from "node:net";

function freePort(): Promise<number> {
  return new Promise((resolve, reject) => {
    const server = createServer();
    server.unref();
    server.on("error", reject);
    server.listen(0, "127.0.0.1", () => {
      const address = server.address();
      server.close(() => resolve(typeof address === "object" && address ? address.port : 0));
    });
  });
}

let moto: ChildProcess | undefined;

export async function setup(): Promise<void> {
  if (process.env.DYNAMODB_ENDPOINT) return;
  const port = await freePort();
  const python = process.env.MOTO_PYTHON ?? "python3";
  moto = spawn(python, ["-m", "moto.server", "-H", "127.0.0.1", "-p", String(port)], { stdio: "ignore" });
  const endpoint = `http://127.0.0.1:${port}`;
  const deadline = Date.now() + 30_000;
  for (;;) {
    try {
      const response = await fetch(`${endpoint}/moto-api/`);
      if (response.ok || response.status < 500) break;
    } catch {
      /* not up yet */
    }
    if (Date.now() > deadline || moto.exitCode !== null) {
      throw new Error(`Could not start moto with "${python} -m moto.server". Install it with: pip install "moto[server]"`);
    }
    await new Promise((r) => setTimeout(r, 200));
  }
  process.env.DYNAMODB_ENDPOINT = endpoint;
}

export async function teardown(): Promise<void> {
  moto?.kill();
}
