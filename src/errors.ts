/** Base class for the errors of this package. */
export class LockClientError extends Error {
  constructor(message: string, options?: { cause?: unknown }) {
    super(message, options);
    this.name = new.target.name;
  }
}

/** The lock could not be acquired (or kept) in time. */
export class LockNotGrantedError extends LockClientError {}

/** The lock is held by someone else and `skipBlockingWait` was set. */
export class LockCurrentlyUnavailableError extends LockNotGrantedError {}

/** The lock table does not exist or is not active. */
export class LockTableDoesNotExistError extends LockClientError {}

/** A session monitor was used on a lock that was acquired without one. */
export class SessionMonitorNotSetError extends LockClientError {}
