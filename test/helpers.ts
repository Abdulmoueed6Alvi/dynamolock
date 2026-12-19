import { randomUUID } from "node:crypto";
import { DynamoDBClient, GetItemCommand, type AttributeValue } from "@aws-sdk/client-dynamodb";
import { afterEach } from "vitest";
import { DynamoDBLockClient, type DynamoDBLockClientOptions } from "../src/index.js";

export function ddb(): DynamoDBClient {
  return new DynamoDBClient({
    endpoint: process.env.DYNAMODB_ENDPOINT,
    region: "us-east-1",
    credentials: { accessKeyId: "testing", secretAccessKey: "testing" },
  });
}

export const db = ddb();

/** A new, empty lock table for each test. */
export async function newTable(options: { partitionKeyName?: string; sortKeyName?: string } = {}): Promise<string> {
  const name = `locks-${randomUUID()}`;
  await DynamoDBLockClient.createLockTable(db, name, options);
  return name;
}

const made: DynamoDBLockClient[] = [];

afterEach(async () => {
  await Promise.all(made.splice(0).map((c) => c.close()));
});

export function client(
  tableName: string,
  ownerName: string,
  options: Partial<DynamoDBLockClientOptions> = {},
): DynamoDBLockClient {
  const c = new DynamoDBLockClient({
    client: db,
    tableName,
    ownerName,
    leaseDuration: 1000,
    heartbeatPeriod: 200,
    ...options,
  });
  made.push(c);
  return c;
}

export async function item(tableName: string, key: string): Promise<Record<string, AttributeValue> | undefined> {
  const result = await db.send(new GetItemCommand({ TableName: tableName, Key: { key: { S: key } } }));
  return result.Item;
}

export const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
export const bytes = (s: string) => new TextEncoder().encode(s);
export const text = (b: Uint8Array | undefined) => (b === undefined ? undefined : new TextDecoder().decode(b));
