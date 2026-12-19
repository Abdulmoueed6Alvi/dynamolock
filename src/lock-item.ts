import type { AttributeValue } from "@aws-sdk/client-dynamodb";
import { millisecondTime, Mutex, uniqueIdentifier } from "./clock.js";
import { LockNotGrantedError, SessionMonitorNotSetError } from "./errors.js";
import type { DynamoDBLockClient, ReleaseLockOptions } from "./client.js";

/** @internal */
export class SessionMonitor {
  constructor(
    readonly safeTimeMs: number,
    readonly callback: (() => unknown) | undefined,
  ) {}

  msUntilDangerZone(lastUpdateMs: number): number {
    return lastUpdateMs + this.safeTimeMs - millisecondTime();
  }

  runCallback(): void {
    const callback = this.callback;
    if (callback === undefined) return;
    // Like the Java client, run it apart from the heartbeat work; never let it throw into the timer.
    queueMicrotask(() => {
      try {
        const result = callback();
        if (result instanceof Promise) result.catch(() => undefined);
      } catch {
        /* the callback's own problem */
      }
    });
  }
}

/** @internal Everything a LockItem is built from. */
export interface LockItemInit {
  partitionKey: string;
  sortKey: string | undefined;
  data: Uint8Array | undefined;
  deleteLockOnRelease: boolean;
  ownerName: string;
  leaseDurationMs: number;
  lookupTimeMs: number;
  recordVersionNumber: string;
  isReleased: boolean;
  sessionMonitor: SessionMonitor | undefined;
  additionalAttributes: Record<string, AttributeValue>;
}

/**
 * A lock: the record this client read from or wrote to the lock table.
 *
 * Release it with `await lock.release()`, or let `await using` do it:
 *
 * ```ts
 * await using lock = await client.acquireLock("orders");
 * ```
 */
export class LockItem {
  readonly partitionKey: string;
  readonly sortKey: string | undefined;
  readonly deleteLockOnRelease: boolean;
  readonly ownerName: string;
  readonly additionalAttributes: Record<string, AttributeValue>;
  /** @internal */
  readonly mutex = new Mutex();
  /** @internal */
  readonly sessionMonitor: SessionMonitor | undefined;
  #client: DynamoDBLockClient;
  #data: Uint8Array | undefined;
  #leaseDurationMs: number;
  #lookupTimeMs: number;
  #recordVersionNumber: string;
  #isReleased: boolean;

  /** @internal */
  constructor(client: DynamoDBLockClient, init: LockItemInit) {
    this.#client = client;
    this.partitionKey = init.partitionKey;
    this.sortKey = init.sortKey;
    this.#data = init.data;
    this.deleteLockOnRelease = init.deleteLockOnRelease;
    this.ownerName = init.ownerName;
    this.#leaseDurationMs = init.leaseDurationMs;
    this.#lookupTimeMs = init.lookupTimeMs;
    this.#recordVersionNumber = init.recordVersionNumber;
    this.#isReleased = init.isReleased;
    this.sessionMonitor = init.sessionMonitor;
    this.additionalAttributes = { ...init.additionalAttributes };
  }

  /** The binary data stored with the lock, if any. */
  get data(): Uint8Array | undefined {
    return this.#data;
  }

  /** The lease duration in milliseconds, as stored in the table. */
  get leaseDuration(): number {
    return this.#leaseDurationMs;
  }

  /** When the lock was last read or refreshed, on this process's monotonic clock (ms). */
  get lookupTime(): number {
    return this.#lookupTimeMs;
  }

  /** The version that changes every time the lock is acquired or heartbeated. */
  get recordVersionNumber(): string {
    return this.#recordVersionNumber;
  }

  get uniqueIdentifier(): string {
    return uniqueIdentifier(this.partitionKey, this.sortKey);
  }

  /** `true` if the lock was released (or marked released in the table when it was read). */
  isReleased(): boolean {
    return this.#isReleased;
  }

  /** `true` if the lease ran out since the last heartbeat (or the lock was released). */
  isExpired(): boolean {
    if (this.#isReleased) return true;
    return millisecondTime() - this.#lookupTimeMs > this.#leaseDurationMs;
  }

  /** Make sure the lock stays held for at least `leaseDurationMs` more, heartbeating if needed. */
  async ensure(leaseDurationMs: number): Promise<void> {
    if (this.#isReleased) throw new LockNotGrantedError("Lock is released");
    if (this.#leaseDurationMs - (millisecondTime() - this.#lookupTimeMs) <= leaseDurationMs) {
      await this.#client.sendHeartbeat(this, { leaseDurationToEnsure: leaseDurationMs });
    }
  }

  /** `true` once the session monitor's safe time without a heartbeat has passed. */
  amIAboutToExpire(): boolean {
    return this.msUntilDangerZone() <= 0;
  }

  /** Milliseconds left until the session monitor's safe time runs out. */
  msUntilDangerZone(): number {
    if (this.sessionMonitor === undefined) throw new SessionMonitorNotSetError("SessionMonitor is not set");
    if (this.#isReleased) throw new Error("Lock is already released");
    return this.sessionMonitor.msUntilDangerZone(this.#lookupTimeMs);
  }

  /** Release the lock (see {@link DynamoDBLockClient.releaseLock}). */
  release(options?: ReleaseLockOptions): Promise<boolean> {
    return this.#client.releaseLock(this, options);
  }

  async [Symbol.asyncDispose](): Promise<void> {
    await this.#client.releaseLock(this);
  }

  /** @internal */
  _updateRecordVersionNumber(rvn: string, lookupTimeMs: number, leaseDurationMs: number): void {
    this.#recordVersionNumber = rvn;
    this.#lookupTimeMs = lookupTimeMs;
    this.#leaseDurationMs = leaseDurationMs;
  }

  /** @internal */
  _updateLookupTime(lookupTimeMs: number): void {
    this.#lookupTimeMs = lookupTimeMs;
  }

  /** @internal */
  _updateData(data: Uint8Array | undefined): void {
    this.#data = data;
  }

  /** @internal */
  _markReleased(): void {
    this.#isReleased = true;
  }

  toString(): string {
    return (
      `LockItem(partitionKey=${JSON.stringify(this.partitionKey)}, sortKey=${JSON.stringify(this.sortKey ?? null)}, ` +
      `ownerName=${JSON.stringify(this.ownerName)}, leaseDuration=${this.#leaseDurationMs}, ` +
      `recordVersionNumber=${JSON.stringify(this.#recordVersionNumber)}, released=${this.#isReleased})`
    );
  }
}
