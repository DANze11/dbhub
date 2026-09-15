import type { SQLResult } from "./interface.js";

/**
 * A `GO`-separated script that failed part-way through.
 *
 * Execution stops at the failing batch, but work before it has run, and a
 * caller told only "batch 3 of 5 failed" cannot tell what that work was. So the
 * output travels with the error instead of being dropped along with the stack.
 *
 * What the output does NOT say is what was kept. Two gaps, both from the driver
 * and the session rather than from this code:
 *
 * - The failing batch may itself have run partly or fully. A statement-level
 *   error does not stop the rest of its batch, and node-mssql's promise API
 *   rejects without the recordsets it collected (`if (err) return reject(err)`),
 *   so that batch's own output is lost. Only its `messages` that arrived before
 *   the error survive.
 * - Output from inside an open transaction describes execution, not commit.
 *   The private session is closed after the failure and the server rolls the
 *   transaction back; `openTransactionRolledBack` says whether that happened.
 *
 * Checked structurally with `isBatchFailure` rather than `instanceof`, so it
 * holds across test doubles and module boundaries that do not share a class.
 */
export interface BatchFailure extends Error {
  /**
   * Output of every batch (and every `GO <n>` run) that completed before the
   * failure, in execution order, plus info messages — including any the
   * failing batch emitted before its error.
   */
  partialResult: SQLResult;
  /** 1-based index of the batch that failed. */
  failedBatch: number;
  totalBatches: number;
  /** 1-based run of a `GO <n>` batch that failed. Present only when n > 1. */
  failedRun?: number;
  totalRuns?: number;
  /**
   * Whether a transaction was still open when the script failed — and so rolled
   * back when the session closed. `true` means changes made inside it are gone
   * even though `partialResult` shows them. Absent when it could not be checked:
   * only a session that reported the error itself is asked, since one that
   * timed out or dropped could leave the check hanging instead.
   */
  openTransactionRolledBack?: boolean;
}

export function batchFailure(
  message: string,
  partialResult: SQLResult,
  failedBatch: number,
  totalBatches: number,
  extra: {
    failedRun?: number;
    totalRuns?: number;
    openTransactionRolledBack?: boolean;
    cause?: unknown;
  } = {}
): BatchFailure {
  const { cause, ...fields } = extra;
  const error = cause === undefined ? new Error(message) : new Error(message, { cause });
  return Object.assign(error, { partialResult, failedBatch, totalBatches }, fields);
}

export function isBatchFailure(error: unknown): error is BatchFailure {
  if (!error || typeof error !== "object") {
    return false;
  }
  const candidate = error as Partial<BatchFailure>;
  return (
    typeof candidate.failedBatch === "number" &&
    typeof candidate.totalBatches === "number" &&
    Array.isArray(candidate.partialResult?.resultSets)
  );
}
