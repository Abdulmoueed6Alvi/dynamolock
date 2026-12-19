import { hostname } from "node:os";
import { randomUUID } from "node:crypto";
import {
  type AttributeValue,
  CreateTableCommand,
  type CreateTableCommandInput,
  type CreateTableCommandOutput,
  DeleteItemCommand,
  DescribeTableCommand,
  type DynamoDBClient,
  GetItemCommand,
  PutItemCommand,
  QueryCommand,
  type QueryCommandInput,
  ScanCommand,
  type ScanCommandInput,
  UpdateItemCommand,
  waitUntilTableExists,
} from "@aws-sdk/client-dynamodb";
import { millisecondTime, sleep, uniqueIdentifier } from "./clock.js";
import {
  LockCurrentlyUnavailableError,
  LockNotGrantedError,
  LockTableDoesNotExistError,
} from "./errors.js";
import { LockItem, SessionMonitor } from "./lock-item.js";

// Attribute names, the same as the Java client's, so both can share a table.
const DATA = "data";
const OWNER_NAME = "ownerName";
const LEASE_DURATION = "leaseDuration";
const RECORD_VERSION_NUMBER = "recordVersionNumber";
const IS_RELEASED = "isReleased";
const IS_RELEASED_VALUE: AttributeValue = { S: "1" };

const PK = "#pk";
const SK = "#sk";
const RVN = "#rvn";
const ON = "#on";
const LD = "#ld";
const D = "#d";
const IR = "#ir";

const ACQUIRE_NEW_PK = `attribute_not_exists(${PK})`;
const ACQUIRE_NEW_PK_SK = `attribute_not_exists(${PK}) AND attribute_not_exists(${SK})`;
const PK_EXISTS_AND_IS_RELEASED = `attribute_exists(${PK}) AND ${IR} = :ir`;
const PK_SK_EXISTS_AND_IS_RELEASED = `attribute_exists(${PK}) AND attribute_exists(${SK}) AND ${IR} = :ir`;
const PK_SK_EXISTS_RVN_SAME_AND_IS_RELEASED = `attribute_exists(${PK}) AND attribute_exists(${SK}) AND ${RVN} = :rvn AND ${IR} = :ir`;
const PK_SK_EXISTS_RVN_SAME = `attribute_exists(${PK}) AND attribute_exists(${SK}) AND ${RVN} = :rvn`;
const PK_SK_EXISTS_OWNER_SAME_RVN_SAME = `${PK_SK_EXISTS_RVN_SAME} AND ${ON} = :on `;
const PK_EXISTS_RVN_SAME_AND_IS_RELEASED = `(attribute_exists(${PK}) AND ${RVN} = :rvn AND ${IR} = :ir)`;
const PK_EXISTS_RVN_SAME = `attribute_exists(${PK}) AND ${RVN} = :rvn`;
const PK_EXISTS_OWNER_SAME_RVN_SAME = `${PK_EXISTS_RVN_SAME} AND ${ON} = :on`;
const UPDATE_IS_RELEASED = `SET ${IR} = :ir`;
const UPDATE_IS_RELEASED_AND_DATA = `${UPDATE_IS_RELEASED}, ${D} = :d`;
const UPDATE_LEASE_AND_RVN = `SET ${LD} = :ld, ${RVN} = :newRvn`;
const UPDATE_LEASE_AND_RVN_REMOVE_DATA = `${UPDATE_LEASE_AND_RVN} REMOVE ${D}`;
const UPDATE_LEASE_AND_RVN_AND_DATA = `${UPDATE_LEASE_AND_RVN}, ${D} = :d`;
const REMOVE_IS_RELEASED = ` REMOVE ${IR} `;

const DEFAULT_BUFFER_MS = 1000;

type Item = Record<string, AttributeValue>;

/** Something that logs; `console` works. Defaults to logging nothing. */
export interface Logger {
  debug?(message: string, ...rest: unknown[]): void;
  info?(message: string, ...rest: unknown[]): void;
  warn?(message: string, ...rest: unknown[]): void;
}

export interface DynamoDBLockClientOptions {
  /** An AWS SDK v3 DynamoDB client (`new DynamoDBClient({})`). */
  client: DynamoDBClient;
  /** The lock table. */
  tableName: string;
  /** Name of the table's partition key. Default `"key"`. */
  partitionKeyName?: string;
  /** Name of the sort key, if the table has one. */
  sortKeyName?: string;
  /** Identifies this client in the table. Default: host name + random UUID. */
  ownerName?: string;
  /** Milliseconds a lock stays held without a heartbeat. Default 20000. */
  leaseDuration?: number;
  /** Milliseconds between heartbeats of the background loop. Default 5000. */
  heartbeatPeriod?: number;
  /** Heartbeat every held lock in the background. Default `true`. Without it, call `sendHeartbeat`. */
  createHeartbeatBackgroundThread?: boolean;
  /** Keep locks when a heartbeat fails with HTTP 503 (DynamoDB unavailable). Default `false`. */
  holdLockOnServiceUnavailable?: boolean;
  /** Locks of other owners remembered for `skipBlockingWait`. Default 10000. */
  maxLockObservationCacheSize?: number;
  /** Where to log what happens. Default: nowhere. */
  logger?: Logger;
}

export interface AcquireLockOptions {
  /** Sort key value, required when the table has a sort key. */
  sortKey?: string;
  /** Bytes to store with the lock. */
  data?: Uint8Array;
  /** Write `data` even if the lock already had data. Default `true`. */
  replaceData?: boolean;
  /** Delete the item on release instead of marking it released. Default `true`. */
  deleteLockOnRelease?: boolean;
  /** Fail if there is no item for this lock. */
  acquireOnlyIfLockAlreadyExists?: boolean;
  /** Milliseconds between checks while waiting. Default 1000. */
  refreshPeriod?: number;
  /** Extra milliseconds to wait beyond one lease. Default 1000. */
  additionalTimeToWaitForLock?: number;
  /** Extra attributes to store, as DynamoDB attribute values (`{ S: "..." }`). */
  additionalAttributes?: Item;
  /** Update the item instead of replacing it, keeping attributes this client does not know about. */
  updateExistingLockRecord?: boolean;
  /** Only take a released lock if its record version number has not changed since it was read. */
  acquireReleasedLocksConsistently?: boolean;
  /** Throw `LockCurrentlyUnavailableError` at once if someone holds the lock, instead of waiting. */
  skipBlockingWait?: boolean;
  /** Return the lock this client already holds instead of failing. */
  reentrant?: boolean;
  /** With a callback: milliseconds after the last heartbeat when the lock counts as about to expire. */
  safeTimeWithoutHeartbeat?: number;
  /** Called when that time passes without a heartbeat. */
  sessionMonitorCallback?: () => unknown;
}

export interface ReleaseLockOptions {
  /** Delete the item (default: the lock's `deleteLockOnRelease`), or only mark it released, keeping its data. */
  deleteLock?: boolean;
  /** Clean up locally even if DynamoDB cannot be reached. */
  bestEffort?: boolean;
  /** New data to leave in the item when it is not deleted. */
  data?: Uint8Array;
}

export interface SendHeartbeatOptions {
  /** Lease to set for this heartbeat, in milliseconds. Default: the client's lease duration. */
  leaseDurationToEnsure?: number;
  /** New data to store with the lock. */
  data?: Uint8Array;
  /** Remove the lock's data. */
  deleteData?: boolean;
}

export interface CreateLockTableOptions {
  partitionKeyName?: string;
  sortKeyName?: string;
  /** Provisioned read capacity; with `writeCapacity`. Default: on-demand billing. */
  readCapacity?: number;
  writeCapacity?: number;
  /** Resolve once the table is active (waits up to `maxWaitSeconds`, default 300). */
  wait?: boolean;
  maxWaitSeconds?: number;
}

interface Acquire {
  partitionKey: string;
  sortKey: string | undefined;
  deleteLockOnRelease: boolean;
  monitor: SessionMonitor | undefined;
  data: Uint8Array | undefined;
  item: Item;
  rvn: string;
  additionalAttributes: Item;
}

class LockObservation {
  readonly rvn: string;
  readonly lookupTimeMs: number;
  readonly leaseDurationMs: number;
  constructor(item: LockItem) {
    this.rvn = item.recordVersionNumber;
    this.lookupTimeMs = item.lookupTime;
    this.leaseDurationMs = item.leaseDuration;
  }
  isExpired(): boolean {
    return millisecondTime() - this.lookupTimeMs > this.leaseDurationMs;
  }
  isOlderThan(now: number, ageMs: number): boolean {
    return now - this.lookupTimeMs > ageMs;
  }
}

function errorName(error: unknown): string {
  return typeof error === "object" && error !== null && "name" in error ? String((error as Error).name) : "";
}

/** An error DynamoDB answered with (as opposed to a network or client-side failure). */
function isServiceError(error: unknown): boolean {
  if (typeof error !== "object" || error === null) return false;
  const meta = (error as { $metadata?: { httpStatusCode?: number } }).$metadata;
  return meta !== undefined && typeof meta.httpStatusCode === "number";
}

function isServiceUnavailable(error: unknown): boolean {
  if (!isServiceError(error)) return false;
  const status = (error as { $metadata: { httpStatusCode: number } }).$metadata.httpStatusCode;
  return status === 503 || errorName(error) === "ServiceUnavailable";
}

function msOption(value: number | undefined, name: string, fallback: number): number {
  if (value === undefined) return fallback;
  if (!Number.isFinite(value) || value < 0) throw new RangeError(`${name} must be a non-negative number of milliseconds`);
  return Math.round(value);
}

function copyBytes(data: Uint8Array): Uint8Array {
  return Uint8Array.from(data);
}

/**
 * Distributed locks stored in a DynamoDB table.
 *
 * The table layout, attribute names and locking protocol are those of AWS's Java lock
 * client (`com.amazonaws:dynamodb-lock-client`), so Node.js and Java processes (and
 * Python ones using pydynamolock) can lock the same items in the same table.
 */
export class DynamoDBLockClient {
  readonly dynamodb: DynamoDBClient;
  readonly tableName: string;
  readonly partitionKeyName: string;
  readonly sortKeyName: string | undefined;
  readonly ownerName: string;
  /** Milliseconds. */
  readonly leaseDuration: number;
  /** Milliseconds. */
  readonly heartbeatPeriod: number;
  readonly holdLockOnServiceUnavailable: boolean;
  readonly maxLockObservationCacheSize: number;
  #logger: Logger;
  #locks = new Map<string, LockItem>();
  #notMyLocks = new Map<string, LockObservation>();
  #sessionMonitors = new Map<string, NodeJS.Timeout>();
  #heartbeatTimer: NodeJS.Timeout | undefined;
  #heartbeatRun: Promise<void> | undefined;
  #heartbeatEnabled: boolean;
  #closed = false;

  constructor(options: DynamoDBLockClientOptions) {
    if (options === undefined || options.client === undefined || options.client === null) {
      throw new TypeError("DynamoDB client object cannot be null");
    }
    if (!options.tableName) throw new TypeError("Table name cannot be empty");
    this.dynamodb = options.client;
    this.tableName = options.tableName;
    this.partitionKeyName = options.partitionKeyName ?? "key";
    this.sortKeyName = options.sortKeyName;
    this.ownerName = options.ownerName ?? `${hostname()}${randomUUID()}`;
    this.leaseDuration = msOption(options.leaseDuration, "leaseDuration", 20_000);
    this.heartbeatPeriod = msOption(options.heartbeatPeriod, "heartbeatPeriod", 5_000);
    this.holdLockOnServiceUnavailable = options.holdLockOnServiceUnavailable ?? false;
    this.maxLockObservationCacheSize = options.maxLockObservationCacheSize ?? 10_000;
    this.#logger = options.logger ?? {};
    this.#heartbeatEnabled = options.createHeartbeatBackgroundThread ?? true;
    if (this.#heartbeatEnabled) {
      if (this.leaseDuration < 2 * this.heartbeatPeriod) {
        throw new RangeError(
          "Heartbeat period must be no more than half the length of the lease duration, or locks might expire " +
            "due to the heartbeat thread taking too long to update them (4+ times shorter is better)",
        );
      }
      this.#scheduleHeartbeats(this.heartbeatPeriod);
    }
  }

  // -- the table -------------------------------------------------------------------

  /** `true` if the lock table exists and is ACTIVE or UPDATING. */
  async lockTableExists(): Promise<boolean> {
    try {
      const result = await this.dynamodb.send(new DescribeTableCommand({ TableName: this.tableName }));
      const status = result.Table?.TableStatus;
      return status === "ACTIVE" || status === "UPDATING";
    } catch (error) {
      if (errorName(error) === "ResourceNotFoundException") return false;
      throw error;
    }
  }

  /** Throw {@link LockTableDoesNotExistError} unless the lock table exists. */
  async assertLockTableExists(): Promise<void> {
    let exists: boolean;
    try {
      exists = await this.lockTableExists();
    } catch (error) {
      throw new LockTableDoesNotExistError(`Lock table ${this.tableName} does not exist`, { cause: error });
    }
    if (!exists) throw new LockTableDoesNotExistError(`Lock table ${this.tableName} does not exist`);
  }

  /** Create a lock table with string keys (on-demand billing unless capacities are given). */
  static async createLockTable(
    client: DynamoDBClient,
    tableName: string,
    options: CreateLockTableOptions = {},
  ): Promise<CreateTableCommandOutput> {
    const partitionKeyName = options.partitionKeyName ?? "key";
    const input: CreateTableCommandInput = {
      TableName: tableName,
      KeySchema: [{ AttributeName: partitionKeyName, KeyType: "HASH" }],
      AttributeDefinitions: [{ AttributeName: partitionKeyName, AttributeType: "S" }],
    };
    if (options.sortKeyName !== undefined) {
      input.KeySchema!.push({ AttributeName: options.sortKeyName, KeyType: "RANGE" });
      input.AttributeDefinitions!.push({ AttributeName: options.sortKeyName, AttributeType: "S" });
    }
    if (options.readCapacity !== undefined || options.writeCapacity !== undefined) {
      if (options.readCapacity === undefined || options.writeCapacity === undefined) {
        throw new TypeError("give both readCapacity and writeCapacity, or neither");
      }
      input.ProvisionedThroughput = {
        ReadCapacityUnits: options.readCapacity,
        WriteCapacityUnits: options.writeCapacity,
      };
    } else {
      input.BillingMode = "PAY_PER_REQUEST";
    }
    const response = await client.send(new CreateTableCommand(input));
    if (options.wait) {
      await waitUntilTableExists(
        { client, maxWaitTime: options.maxWaitSeconds ?? 300 },
        { TableName: tableName },
      );
    }
    return response;
  }

  // -- acquiring -------------------------------------------------------------------

  /**
   * Acquire a lock, waiting for it if someone else holds it.
   *
   * If the lock is held, the client watches it: when its record version number has not
   * changed for a whole lease duration, the owner is considered gone and the lock is taken
   * over. The call gives up (throwing {@link LockNotGrantedError}) after that lease duration
   * plus `additionalTimeToWaitForLock` (default 1000 ms).
   */
  async acquireLock(partitionKey: string, options: AcquireLockOptions = {}): Promise<LockItem> {
    if (partitionKey === undefined || partitionKey === null) {
      throw new TypeError("Cannot acquire lock when key is null");
    }
    const sortKey = options.sortKey;
    this.#checkSortKey(sortKey);
    if (options.reentrant && this.hasLock(partitionKey, sortKey)) {
      const held = this.#locks.get(uniqueIdentifier(partitionKey, sortKey));
      if (held !== undefined && !held.isExpired()) return held;
    }
    const extra: Item = { ...(options.additionalAttributes ?? {}) };
    const reserved = new Set([this.partitionKeyName, OWNER_NAME, LEASE_DURATION, RECORD_VERSION_NUMBER, DATA]);
    if (this.sortKeyName !== undefined) reserved.add(this.sortKeyName);
    if (Object.keys(extra).some((k) => reserved.has(k))) {
      throw new TypeError(
        "Additional attribute cannot be one of the following types: " +
          `${this.partitionKeyName}, ${OWNER_NAME}, ${LEASE_DURATION}, ${RECORD_VERSION_NUMBER}, ${DATA}`,
      );
    }
    const replaceData = options.replaceData ?? true;
    const deleteLockOnRelease = options.deleteLockOnRelease ?? true;
    const updateExisting = options.updateExistingLockRecord ?? false;
    const consistent = options.acquireReleasedLocksConsistently ?? false;
    const skipBlockingWait = options.skipBlockingWait ?? false;
    const onlyIfExists = options.acquireOnlyIfLockAlreadyExists ?? false;
    let msToWait = msOption(options.additionalTimeToWaitForLock, "additionalTimeToWaitForLock", DEFAULT_BUFFER_MS);
    const refreshMs = msOption(options.refreshPeriod, "refreshPeriod", DEFAULT_BUFFER_MS);
    let monitor: SessionMonitor | undefined;
    if (options.safeTimeWithoutHeartbeat !== undefined) {
      const safeMs = msOption(options.safeTimeWithoutHeartbeat, "safeTimeWithoutHeartbeat", 0);
      if (safeMs <= this.heartbeatPeriod) {
        throw new RangeError("safeTimeWithoutHeartbeat must be greater than the heartbeat period");
      }
      if (safeMs >= this.leaseDuration) {
        throw new RangeError("safeTimeWithoutHeartbeat must be less than the lock's lease duration");
      }
      monitor = new SessionMonitor(safeMs, options.sessionMonitorCallback);
    }

    const start = millisecondTime();
    let trying: LockItem | undefined;
    let sleptOneLease = false;
    for (;;) {
      try {
        try {
          const existing = await this.getLockFromDynamoDB(partitionKey, { sortKey, deleteLockOnRelease });
          if (onlyIfExists && existing === undefined) throw new LockNotGrantedError("Lock does not exist.");
          let knownExpired = false;
          if (skipBlockingWait && existing !== undefined && !existing.isExpired()) {
            knownExpired = this.#observedLockIsExpired(existing);
            if (!knownExpired) {
              throw new LockCurrentlyUnavailableError("The lock being requested is being held by another client.");
            }
            trying = existing;
          }

          let newData: Uint8Array | undefined;
          if (replaceData) newData = options.data;
          else if (existing !== undefined) newData = existing.data;
          if (newData === undefined) newData = options.data;

          const item: Item = { ...extra };
          item[this.partitionKeyName] = { S: partitionKey };
          item[OWNER_NAME] = { S: this.ownerName };
          item[LEASE_DURATION] = { S: String(this.leaseDuration) };
          const rvn = randomUUID();
          item[RECORD_VERSION_NUMBER] = { S: rvn };
          if (this.sortKeyName !== undefined) item[this.sortKeyName] = { S: sortKey! };
          if (newData !== undefined) item[DATA] = { B: copyBytes(newData) };

          const o: Acquire = {
            partitionKey,
            sortKey,
            deleteLockOnRelease,
            monitor,
            data: newData === undefined ? undefined : copyBytes(newData),
            item,
            rvn,
            additionalAttributes: extra,
          };
          if (existing === undefined && !onlyIfExists) return await this.#upsertNewLock(o, updateExisting);
          if (existing !== undefined && existing.isReleased()) {
            return await this.#upsertReleasedLock(o, existing, updateExisting, consistent);
          }
          if (existing === undefined) throw new LockNotGrantedError("Lock does not exist.");
          if (trying === undefined) {
            // Someone holds the lock: watch it for a lease period.
            trying = existing;
            if (!sleptOneLease) {
              sleptOneLease = true;
              msToWait += existing.leaseDuration;
            }
          } else if (trying.recordVersionNumber === existing.recordVersionNumber) {
            if (knownExpired || trying.isExpired()) return await this.#upsertExpiredLock(o, existing, updateExisting);
          } else {
            // The owner heartbeated (or someone else took it): start over.
            trying = existing;
          }
        } catch (error) {
          if (error instanceof LockNotGrantedError) throw error;
          const name = errorName(error);
          if (name === "ConditionalCheckFailedException") {
            this.#logger.debug?.("Someone else acquired the lock", error);
            if (skipBlockingWait) {
              throw new LockCurrentlyUnavailableError("Could not acquire lock because someone else acquired it", {
                cause: error,
              });
            }
            throw new LockNotGrantedError("Could not acquire lock because someone else acquired it", { cause: error });
          }
          if (name === "ProvisionedThroughputExceededException") {
            throw new LockNotGrantedError(
              "Could not acquire lock because provisioned throughput for the table exceeded",
              { cause: error },
            );
          }
          if (isServiceError(error)) throw error;
          // Network trouble talking to DynamoDB: keep trying until the time runs out.
          this.#logger.warn?.("Could not acquire lock because of a client side failure talking to DynamoDB", error);
        }
      } catch (error) {
        if (error instanceof LockCurrentlyUnavailableError) throw error; // skipBlockingWait: never wait
        if (error instanceof LockNotGrantedError) {
          if (millisecondTime() - start > msToWait) throw error;
        } else {
          throw error;
        }
      }
      if (millisecondTime() - start > msToWait) {
        throw new LockNotGrantedError(`Didn't acquire lock after sleeping for ${millisecondTime() - start} milliseconds`);
      }
      await sleep(refreshMs);
    }
  }

  /** Like {@link acquireLock}, but resolve to `undefined` instead of throwing when the lock is not granted. */
  async tryAcquireLock(partitionKey: string, options: AcquireLockOptions = {}): Promise<LockItem | undefined> {
    try {
      return await this.acquireLock(partitionKey, options);
    } catch (error) {
      if (error instanceof LockNotGrantedError) return undefined;
      throw error;
    }
  }

  /** `true` if this client holds that lock and it has not expired. */
  hasLock(partitionKey: string, sortKey?: string): boolean {
    const lock = this.#locks.get(uniqueIdentifier(partitionKey, sortKey));
    return lock !== undefined && !lock.isExpired();
  }

  #observedLockIsExpired(lock: LockItem): boolean {
    const ident = lock.uniqueIdentifier;
    const cached = this.#notMyLocks.get(ident);
    if (cached !== undefined && cached.rvn === lock.recordVersionNumber) return cached.isExpired();
    if (this.#notMyLocks.size >= this.maxLockObservationCacheSize) this.#evictNotMyLocks();
    this.#notMyLocks.set(ident, new LockObservation(lock));
    return false;
  }

  #evictNotMyLocks(): void {
    const now = millisecondTime();
    for (const [key, obs] of this.#notMyLocks) {
      if (obs.isOlderThan(now, obs.leaseDurationMs * 2)) this.#notMyLocks.delete(key);
    }
    let remaining = this.#notMyLocks.size - this.maxLockObservationCacheSize + 1;
    for (const key of this.#notMyLocks.keys()) {
      if (remaining-- <= 0) break;
      this.#notMyLocks.delete(key);
    }
  }

  #keys(partitionKey: string, sortKey: string | undefined): Item {
    const key: Item = { [this.partitionKeyName]: { S: partitionKey } };
    if (this.sortKeyName !== undefined && sortKey !== undefined) key[this.sortKeyName] = { S: sortKey };
    return key;
  }

  static #updateExpression(item: Item, names: Record<string, string>, values: Item): string {
    const parts: string[] = [];
    Object.entries(item).forEach(([name, value], i) => {
      names[`#k${i}`] = name;
      values[`:v${i}`] = value;
      parts.push(`#k${i}=:v${i}`);
    });
    return "SET " + parts.join(",");
  }

  #withoutKeys(item: Item): Item {
    const copy = { ...item };
    delete copy[this.partitionKeyName];
    if (this.sortKeyName !== undefined) delete copy[this.sortKeyName];
    return copy;
  }

  async #upsertNewLock(o: Acquire, updateExisting: boolean): Promise<LockItem> {
    const names: Record<string, string> = { [PK]: this.partitionKeyName };
    let condition = ACQUIRE_NEW_PK;
    if (this.sortKeyName !== undefined) {
      condition = ACQUIRE_NEW_PK_SK;
      names[SK] = this.sortKeyName;
    }
    if (updateExisting) {
      const values: Item = {};
      const expression = DynamoDBLockClient.#updateExpression(this.#withoutKeys(o.item), names, values);
      return this.#writeAndMonitor(
        o,
        new UpdateItemCommand({
          TableName: this.tableName,
          Key: this.#keys(o.partitionKey, o.sortKey),
          UpdateExpression: expression,
          ExpressionAttributeNames: names,
          ExpressionAttributeValues: values,
          ConditionExpression: condition,
        }),
      );
    }
    return this.#writeAndMonitor(
      o,
      new PutItemCommand({
        TableName: this.tableName,
        Item: o.item,
        ConditionExpression: condition,
        ExpressionAttributeNames: names,
      }),
    );
  }

  async #upsertReleasedLock(
    o: Acquire,
    existing: LockItem,
    updateExisting: boolean,
    consistent: boolean,
  ): Promise<LockItem> {
    const names: Record<string, string> = {};
    const values: Item = {};
    if (consistent) {
      values[":rvn"] = { S: existing.recordVersionNumber };
      names[RVN] = RECORD_VERSION_NUMBER;
    }
    names[PK] = this.partitionKeyName;
    names[IR] = IS_RELEASED;
    let condition: string;
    if (this.sortKeyName !== undefined) {
      condition = consistent ? PK_SK_EXISTS_RVN_SAME_AND_IS_RELEASED : PK_SK_EXISTS_AND_IS_RELEASED;
      names[SK] = this.sortKeyName;
    } else {
      condition = consistent ? PK_EXISTS_RVN_SAME_AND_IS_RELEASED : PK_EXISTS_AND_IS_RELEASED;
    }
    values[":ir"] = IS_RELEASED_VALUE;
    return this.#replaceExisting(o, existing, updateExisting, condition, names, values);
  }

  async #upsertExpiredLock(o: Acquire, existing: LockItem, updateExisting: boolean): Promise<LockItem> {
    const values: Item = { ":rvn": { S: existing.recordVersionNumber } };
    const names: Record<string, string> = { [PK]: this.partitionKeyName, [RVN]: RECORD_VERSION_NUMBER };
    let condition = PK_EXISTS_RVN_SAME;
    if (this.sortKeyName !== undefined) {
      condition = PK_SK_EXISTS_RVN_SAME;
      names[SK] = this.sortKeyName;
    }
    return this.#replaceExisting(o, existing, updateExisting, condition, names, values);
  }

  async #replaceExisting(
    o: Acquire,
    existing: LockItem,
    updateExisting: boolean,
    condition: string,
    names: Record<string, string>,
    values: Item,
  ): Promise<LockItem> {
    if (updateExisting) {
      names[IR] = IS_RELEASED;
      const expression =
        DynamoDBLockClient.#updateExpression(this.#withoutKeys(o.item), names, values) + REMOVE_IS_RELEASED;
      return this.#writeAndMonitor(
        o,
        new UpdateItemCommand({
          TableName: this.tableName,
          Key: this.#keys(existing.partitionKey, existing.sortKey),
          UpdateExpression: expression,
          ExpressionAttributeNames: names,
          ExpressionAttributeValues: values,
          ConditionExpression: condition,
        }),
      );
    }
    return this.#writeAndMonitor(
      o,
      new PutItemCommand({
        TableName: this.tableName,
        Item: o.item,
        ConditionExpression: condition,
        ExpressionAttributeNames: names,
        ExpressionAttributeValues: values,
      }),
    );
  }

  async #writeAndMonitor(o: Acquire, command: PutItemCommand | UpdateItemCommand): Promise<LockItem> {
    const lastUpdated = millisecondTime();
    // The two command types share a client; the cast keeps the SDK's overloads happy.
    await this.dynamodb.send(command as PutItemCommand);
    const lock = new LockItem(this, {
      partitionKey: o.partitionKey,
      sortKey: o.sortKey,
      data: o.data,
      deleteLockOnRelease: o.deleteLockOnRelease,
      ownerName: this.ownerName,
      leaseDurationMs: this.leaseDuration,
      lookupTimeMs: lastUpdated,
      recordVersionNumber: o.rvn,
      isReleased: false,
      sessionMonitor: o.monitor,
      additionalAttributes: o.additionalAttributes,
    });
    this.#locks.set(lock.uniqueIdentifier, lock);
    this.#notMyLocks.delete(lock.uniqueIdentifier);
    this.#tryAddSessionMonitor(lock.uniqueIdentifier, lock);
    return lock;
  }

  // -- releasing -------------------------------------------------------------------

  /**
   * Release a lock this client holds.
   *
   * Resolves to `false` if the lock is not this client's or someone else took it in the meantime.
   */
  async releaseLock(lock: LockItem, options: ReleaseLockOptions = {}): Promise<boolean> {
    if (lock === undefined || lock === null) throw new TypeError("Cannot release null lock");
    if (lock.ownerName !== this.ownerName) return false;
    const deleteLock = options.deleteLock ?? lock.deleteLockOnRelease;
    return lock.mutex.run(async () => {
      try {
        this.#locks.delete(lock.uniqueIdentifier);
        const values: Item = { ":rvn": { S: lock.recordVersionNumber }, ":on": { S: lock.ownerName } };
        const names: Record<string, string> = {
          [PK]: this.partitionKeyName,
          [ON]: OWNER_NAME,
          [RVN]: RECORD_VERSION_NUMBER,
        };
        let condition = PK_EXISTS_OWNER_SAME_RVN_SAME;
        if (this.sortKeyName !== undefined) {
          condition = PK_SK_EXISTS_OWNER_SAME_RVN_SAME;
          names[SK] = this.sortKeyName;
        }
        const key = this.#keys(lock.partitionKey, lock.sortKey);
        if (deleteLock) {
          await this.dynamodb.send(
            new DeleteItemCommand({
              TableName: this.tableName,
              Key: key,
              ConditionExpression: condition,
              ExpressionAttributeNames: names,
              ExpressionAttributeValues: values,
            }),
          );
        } else {
          names[IR] = IS_RELEASED;
          values[":ir"] = IS_RELEASED_VALUE;
          let expression = UPDATE_IS_RELEASED;
          if (options.data !== undefined) {
            expression = UPDATE_IS_RELEASED_AND_DATA;
            names[D] = DATA;
            values[":d"] = { B: copyBytes(options.data) };
          }
          await this.dynamodb.send(
            new UpdateItemCommand({
              TableName: this.tableName,
              Key: key,
              UpdateExpression: expression,
              ConditionExpression: condition,
              ExpressionAttributeNames: names,
              ExpressionAttributeValues: values,
            }),
          );
        }
      } catch (error) {
        if (errorName(error) === "ConditionalCheckFailedException") {
          this.#logger.debug?.("Someone else acquired the lock before it was released");
          return false;
        }
        if (!options.bestEffort) throw error;
        this.#logger.warn?.("Ignoring an error and continuing to clean up", error);
      }
      lock._markReleased();
      this.#removeSessionMonitor(lock.uniqueIdentifier);
      return true;
    });
  }

  /** Release every lock this client holds. */
  async releaseAllLocks(): Promise<void> {
    for (const lock of [...this.#locks.values()]) {
      try {
        await this.releaseLock(lock);
      } catch (error) {
        this.#logger.warn?.(`Failed to release lock ${lock.uniqueIdentifier}, continuing`, error);
      }
    }
  }

  // -- reading ---------------------------------------------------------------------

  /**
   * The lock if this client holds it, else what the table says (`undefined` if free or released).
   *
   * A lock read from the table that someone else holds is returned with an empty record
   * version number and zero lookup time, as the Java client does, so it reads as expired.
   */
  async getLock(partitionKey: string, sortKey?: string): Promise<LockItem | undefined> {
    this.#checkSortKey(sortKey);
    const local = this.#locks.get(uniqueIdentifier(partitionKey, sortKey));
    if (local !== undefined) return local;
    const lock = await this.getLockFromDynamoDB(partitionKey, { sortKey });
    if (lock === undefined || lock.isReleased()) return undefined;
    lock._updateRecordVersionNumber("", 0, lock.leaseDuration);
    return lock;
  }

  /** Read the lock item from the table (consistent read), or `undefined` if there is none. */
  async getLockFromDynamoDB(
    partitionKey: string,
    options: { sortKey?: string; deleteLockOnRelease?: boolean } = {},
  ): Promise<LockItem | undefined> {
    this.#checkSortKey(options.sortKey);
    const result = await this.dynamodb.send(
      new GetItemCommand({
        TableName: this.tableName,
        Key: this.#keys(partitionKey, options.sortKey),
        ConsistentRead: true,
      }),
    );
    if (result.Item === undefined || Object.keys(result.Item).length === 0) return undefined;
    return this.#lockFromItem(partitionKey, options.sortKey, options.deleteLockOnRelease ?? false, result.Item);
  }

  /** Every lock item in the table (a scan; pages are fetched as you iterate). */
  async *getAllLocksFromDynamoDB(options: { deleteOnRelease?: boolean } = {}): AsyncGenerator<LockItem> {
    const input: ScanCommandInput = { TableName: this.tableName };
    for (;;) {
      const page = await this.dynamodb.send(new ScanCommand(input));
      for (const item of page.Items ?? []) {
        yield this.#lockFromScanned(item[this.partitionKeyName]!.S!, options.deleteOnRelease ?? false, item);
      }
      if (page.LastEvaluatedKey === undefined) return;
      input.ExclusiveStartKey = page.LastEvaluatedKey;
    }
  }

  /** Every lock item with this partition key (useful with a sort key). */
  async *getLocksByPartitionKey(
    partitionKey: string,
    options: { deleteOnRelease?: boolean } = {},
  ): AsyncGenerator<LockItem> {
    const input: QueryCommandInput = {
      TableName: this.tableName,
      KeyConditionExpression: `${PK} = :pk`,
      ExpressionAttributeNames: { [PK]: this.partitionKeyName },
      ExpressionAttributeValues: { ":pk": { S: partitionKey } },
    };
    for (;;) {
      const page = await this.dynamodb.send(new QueryCommand(input));
      for (const item of page.Items ?? []) {
        yield this.#lockFromScanned(partitionKey, options.deleteOnRelease ?? false, item);
      }
      if (page.LastEvaluatedKey === undefined) return;
      input.ExclusiveStartKey = page.LastEvaluatedKey;
    }
  }

  #lockFromScanned(partitionKey: string, deleteOnRelease: boolean, item: Item): LockItem {
    let sortKey: string | undefined;
    if (this.sortKeyName !== undefined && item[this.sortKeyName] !== undefined) sortKey = item[this.sortKeyName]!.S;
    return this.#lockFromItem(partitionKey, sortKey, deleteOnRelease, item);
  }

  #lockFromItem(partitionKey: string, sortKey: string | undefined, deleteLockOnRelease: boolean, raw: Item): LockItem {
    const item = { ...raw };
    const dataAttr = item[DATA];
    delete item[DATA];
    const data = dataAttr?.B !== undefined ? copyBytes(dataAttr.B) : undefined;
    const owner = item[OWNER_NAME]?.S ?? "";
    delete item[OWNER_NAME];
    const lease = Number.parseInt(item[LEASE_DURATION]?.S ?? "0", 10);
    delete item[LEASE_DURATION];
    const rvn = item[RECORD_VERSION_NUMBER]?.S ?? "";
    delete item[RECORD_VERSION_NUMBER];
    const released = IS_RELEASED in item;
    delete item[IS_RELEASED];
    delete item[this.partitionKeyName];
    // Like the Java client, the sort key stays among the additional attributes.
    return new LockItem(this, {
      partitionKey,
      sortKey,
      data,
      deleteLockOnRelease,
      ownerName: owner,
      leaseDurationMs: Number.isNaN(lease) ? 0 : lease,
      lookupTimeMs: millisecondTime(),
      recordVersionNumber: rvn,
      isReleased: released,
      sessionMonitor: undefined,
      additionalAttributes: item,
    });
  }

  #checkSortKey(sortKey: string | undefined): void {
    if (this.sortKeyName !== undefined && sortKey === undefined) {
      throw new TypeError(`The lock table has a sort key (${this.sortKeyName}); pass sortKey`);
    }
    if (this.sortKeyName === undefined && sortKey !== undefined) {
      throw new TypeError("The lock table has no sort key; do not pass sortKey");
    }
  }

  // -- heartbeats ------------------------------------------------------------------

  /**
   * Renew a lock's lease (and optionally change or remove its data).
   *
   * Throws {@link LockNotGrantedError} if the lock expired, was released or was taken by someone else.
   */
  async sendHeartbeat(lock: LockItem, options: SendHeartbeatOptions = {}): Promise<void> {
    if (lock === undefined || lock === null) throw new TypeError("Cannot send heartbeat for null lock");
    if (options.deleteData && options.data !== undefined) {
      throw new TypeError("data must not be given if deleteData is true");
    }
    const leaseMs = msOption(options.leaseDurationToEnsure, "leaseDurationToEnsure", this.leaseDuration);
    const drop = (message: string, cause?: unknown): never => {
      this.#locks.delete(lock.uniqueIdentifier);
      this.#removeSessionMonitor(lock.uniqueIdentifier);
      throw new LockNotGrantedError(message, cause === undefined ? undefined : { cause });
    };
    const notGranted = () => lock.isExpired() || lock.ownerName !== this.ownerName || lock.isReleased();
    if (notGranted()) drop("Cannot send heartbeat because lock is not granted");
    await lock.mutex.run(async () => {
      if (notGranted()) drop("Cannot send heartbeat because lock is not granted");
      const values: Item = { ":rvn": { S: lock.recordVersionNumber }, ":on": { S: lock.ownerName } };
      const names: Record<string, string> = {
        [PK]: this.partitionKeyName,
        [LD]: LEASE_DURATION,
        [RVN]: RECORD_VERSION_NUMBER,
        [ON]: OWNER_NAME,
      };
      let condition = PK_EXISTS_OWNER_SAME_RVN_SAME;
      if (this.sortKeyName !== undefined) {
        condition = PK_SK_EXISTS_OWNER_SAME_RVN_SAME;
        names[SK] = this.sortKeyName;
      }
      const rvn = randomUUID();
      values[":newRvn"] = { S: rvn };
      values[":ld"] = { S: String(leaseMs) };
      let expression = UPDATE_LEASE_AND_RVN;
      if (options.deleteData) {
        names[D] = DATA;
        expression = UPDATE_LEASE_AND_RVN_REMOVE_DATA;
      } else if (options.data !== undefined) {
        names[D] = DATA;
        values[":d"] = { B: copyBytes(options.data) };
        expression = UPDATE_LEASE_AND_RVN_AND_DATA;
      }
      try {
        const lastUpdate = millisecondTime();
        await this.dynamodb.send(
          new UpdateItemCommand({
            TableName: this.tableName,
            Key: this.#keys(lock.partitionKey, lock.sortKey),
            ConditionExpression: condition,
            UpdateExpression: expression,
            ExpressionAttributeNames: names,
            ExpressionAttributeValues: values,
          }),
        );
        lock._updateRecordVersionNumber(rvn, lastUpdate, leaseMs);
        if (options.deleteData) lock._updateData(undefined);
        else if (options.data !== undefined) lock._updateData(copyBytes(options.data));
      } catch (error) {
        if (errorName(error) === "ConditionalCheckFailedException") {
          drop("Someone else acquired the lock, so we will stop heartbeating it", error);
        }
        if (this.holdLockOnServiceUnavailable && isServiceUnavailable(error)) {
          this.#logger.info?.("DynamoDB Service Unavailable. Holding the lock.");
          lock._updateLookupTime(millisecondTime());
        } else {
          throw error;
        }
      }
    });
  }

  #scheduleHeartbeats(delayMs: number): void {
    if (this.#closed) return;
    this.#heartbeatTimer = setTimeout(() => {
      this.#heartbeatRun = this.#heartbeatAll().finally(() => {
        this.#heartbeatRun = undefined;
      });
    }, delayMs);
    // Like the Java client's daemon thread, heartbeats alone do not keep the process alive.
    this.#heartbeatTimer.unref();
  }

  async #heartbeatAll(): Promise<void> {
    const begin = millisecondTime();
    for (const lock of [...this.#locks.values()]) {
      if (this.#closed) return;
      try {
        await this.sendHeartbeat(lock);
      } catch (error) {
        if (error instanceof LockNotGrantedError) {
          this.#logger.debug?.(`Heartbeat failed for ${lock.uniqueIdentifier}`, error);
        } else {
          this.#logger.warn?.(`Exception sending heartbeat for ${lock.uniqueIdentifier}`, error);
        }
      }
    }
    const elapsed = millisecondTime() - begin;
    this.#scheduleHeartbeats(Math.max(this.heartbeatPeriod - elapsed, 0));
  }

  // -- session monitors ------------------------------------------------------------

  #tryAddSessionMonitor(name: string, lock: LockItem): void {
    this.#removeSessionMonitor(name);
    const monitor = lock.sessionMonitor;
    if (monitor === undefined || monitor.callback === undefined) return;
    const check = (): void => {
      let waitMs: number;
      try {
        waitMs = lock.msUntilDangerZone();
      } catch {
        this.#sessionMonitors.delete(name);
        return;
      }
      if (waitMs > 0) {
        const timer = setTimeout(check, waitMs);
        timer.unref();
        this.#sessionMonitors.set(name, timer);
        return;
      }
      this.#sessionMonitors.delete(name);
      monitor.runCallback();
    };
    check();
  }

  #removeSessionMonitor(name: string): void {
    const timer = this.#sessionMonitors.get(name);
    if (timer !== undefined) {
      clearTimeout(timer);
      this.#sessionMonitors.delete(name);
    }
  }

  // -- lifecycle -------------------------------------------------------------------

  /** Release every held lock and stop the heartbeat loop. */
  async close(): Promise<void> {
    try {
      await this.releaseAllLocks();
    } finally {
      this.#closed = true;
      if (this.#heartbeatTimer !== undefined) clearTimeout(this.#heartbeatTimer);
      if (this.#heartbeatRun !== undefined) await this.#heartbeatRun;
      for (const timer of this.#sessionMonitors.values()) clearTimeout(timer);
      this.#sessionMonitors.clear();
    }
  }

  async [Symbol.asyncDispose](): Promise<void> {
    await this.close();
  }

  toString(): string {
    return `DynamoDBLockClient(table=${JSON.stringify(this.tableName)}, owner=${JSON.stringify(this.ownerName)})`;
  }
}
