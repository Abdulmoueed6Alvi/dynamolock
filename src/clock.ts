import { performance } from "node:perf_hooks";

/** A monotonic clock in whole milliseconds, like the Java client's `System.nanoTime() / 1000000`. */
export function millisecondTime(): number {
  return Math.floor(performance.now());
}

export function uniqueIdentifier(partitionKey: string, sortKey: string | undefined): string {
  const sk = sortKey !== undefined ? `${sortKey.length}:${sortKey}` : "null";
  return `pk:${partitionKey.length}:${partitionKey}|sk:${sk}`;
}

export function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

/** A small async mutex: one holder at a time, in arrival order. */
export class Mutex {
  private tail: Promise<void> = Promise.resolve();

  async run<T>(fn: () => Promise<T>): Promise<T> {
    let release!: () => void;
    const next = new Promise<void>((resolve) => (release = resolve));
    const previous = this.tail;
    this.tail = previous.then(() => next);
    await previous;
    try {
      return await fn();
    } finally {
      release();
    }
  }
}
