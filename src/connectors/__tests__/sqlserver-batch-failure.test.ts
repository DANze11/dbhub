import { describe, it, expect, vi, beforeEach } from "vitest";

/**
 * SQL Server's `executeBatches` (src/connectors/sqlserver/index.ts) runs a
 * `GO`-separated script one batch at a time on a private single-connection
 * pool. A batch that fails must not discard the output of the batches that
 * already ran before it - that output is the only record of what changed.
 * The connector now throws `batchFailure(...)` (src/connectors/batch-failure.ts),
 * carrying the partial result, instead of a plain `Error` that would lose it.
 *
 * These tests mock the `mssql` driver rather than exercising batch failure
 * against a real server: the failure paths under test - a specific driver
 * error shape, a transaction left open when the session is torn down, a
 * `close()` that itself fails - are each a single well-defined branch in
 * `executeBatches`, cheap to force deterministically as a stub outcome and
 * otherwise hard to reproduce on demand. The `vi.mock("mssql", ...)` pattern
 * follows connect-failure-cleanup.test.ts.
 */

const mssqlPoolCtor = vi.fn();

vi.mock("mssql", () => ({
  default: {
    ConnectionPool: function (this: any, ...args: any[]) {
      return mssqlPoolCtor(...args);
    },
  },
}));

const { SQLServerConnector } = await import("../sqlserver/index.js");
const { isBatchFailure } = await import("../batch-failure.js");

const DSN = "sqlserver://u:p@localhost:1433/db";

type BatchOutcome = { recordsets: any[][]; rowsAffected: number[] } | { error: Error };

/**
 * A mock node-mssql `Request`: captures the `info` handler exactly like the
 * real driver's request does, and fires any queued info messages while
 * `.batch()` runs, before resolving/rejecting - mirroring the real driver's
 * event timing (info arrives during execution, not after).
 */
function makeRequest(outcome: BatchOutcome, infoMessages: Array<{ message: string }> = []) {
  const infoHandlers: Array<(info: any) => void> = [];
  return {
    on: vi.fn((event: string, cb: (info: any) => void) => {
      if (event === "info") infoHandlers.push(cb);
    }),
    batch: vi.fn().mockImplementation(async () => {
      infoMessages.forEach((info) => infoHandlers.forEach((cb) => cb(info)));
      if ("error" in outcome) {
        throw outcome.error;
      }
      return { recordsets: outcome.recordsets, rowsAffected: outcome.rowsAffected };
    }),
  };
}

/**
 * A mock node-mssql `Request` standing in for the `@@TRANCOUNT` probe that
 * `hasOpenTransaction` issues on the same pool right after a server-reported
 * batch failure. Lighter than `makeRequest`: the probe never registers an
 * `info` handler, so it only needs `.batch()`.
 */
function makeProbeRequest(outcome: { tc: number } | { error: Error }) {
  return {
    batch: vi.fn().mockImplementation(async () => {
      if ("error" in outcome) {
        throw outcome.error;
      }
      return { recordset: [{ tc: outcome.tc }] };
    }),
  };
}

/**
 * A mock node-mssql `ConnectionPool`, playing the role of the private
 * single-connection `batchPool` that `executeBatches` opens per call. Hands
 * out the given mock requests in order, one per `request()` call.
 */
function makeBatchPool(requests: any[]) {
  let next = 0;
  return {
    connect: vi.fn().mockResolvedValue(undefined),
    request: vi.fn(() => requests[next++]),
    close: vi.fn().mockResolvedValue(undefined),
  };
}

/**
 * Connects a fresh connector through a mocked outer pool. `executeBatches`
 * needs `this.config` set, which only happens via a real `connect()` call -
 * mirrors how connect-failure-cleanup.test.ts gets a connector into a usable
 * state without a real server.
 */
async function connectedConnector() {
  mssqlPoolCtor.mockReturnValueOnce({ connect: vi.fn().mockResolvedValue(undefined) });
  const connector = new SQLServerConnector();
  await connector.connect(DSN);
  return connector;
}

describe("SQL Server executeBatches: partial results on batch failure", () => {
  beforeEach(() => {
    // `mssqlPoolCtor` is a module-level mock reused across every test here,
    // queued per test via `mockReturnValueOnce` (one pool for the outer
    // `connect()`, one for the private batch pool). Plain `mockClear()` -
    // which is all `vi.clearAllMocks()` does - only wipes call/result
    // history; it leaves any *unconsumed* queued return values sitting in
    // the queue. A test that fails before consuming all of its queued pools
    // would leak the leftover into the next test's `new
    // sql.ConnectionPool(...)` calls, handing it the wrong mock pool.
    // `mockReset()` also drops the queue itself.
    mssqlPoolCtor.mockReset();
  });

  // A GO script with 3 batches where the middle one fails: the error must be a
  // batch failure naming which batch failed, out of how many, carrying the
  // server's own message.
  it("reports a batch failure naming batch 2 of 3 with the server's error text", async () => {
    const connector = await connectedConnector();
    const req1 = makeRequest({ recordsets: [[{ a: 1 }]], rowsAffected: [1] });
    // No `number` on this error: this test is about the failure message and
    // batch attribution, not the post-failure @@TRANCOUNT probe, which has
    // its own dedicated tests below.
    const req2 = makeRequest({ error: new Error("Invalid object name 'nope'.") });
    const batchPool = makeBatchPool([req1, req2]);
    mssqlPoolCtor.mockReturnValueOnce(batchPool);

    const script = "SELECT 1\nGO\nSELECT 2\nGO\nSELECT 3";
    const error: any = await connector.executeSQL(script, {}).catch((e) => e);

    expect(isBatchFailure(error)).toBe(true);
    expect(error.message).toContain("batch 2 of 3");
    expect(error.message).toContain("Invalid object name 'nope'.");
    expect(error.failedBatch).toBe(2);
    expect(error.totalBatches).toBe(3);
    expect(error.partialResult.resultSets).toHaveLength(1);
    expect(error.partialResult.resultSets[0].rows).toEqual([{ a: 1 }]);
    expect(error.partialResult.resultSets[0].rowCount).toBe(1);
  });

  // Execution must stop at the first failure: the third batch's SQL must never
  // reach a `.batch()` call. A server-reported error (a `number` on the driver
  // error) also makes `executeBatches` issue one more request - the
  // post-failure @@TRANCOUNT probe on the same pool - so the assertion here is
  // about *which SQL ran*, not the raw request count (covered by the
  // `openTransactionRolledBack` tests below).
  it("does not run the batch after the one that failed", async () => {
    const connector = await connectedConnector();
    const req1 = makeRequest({ recordsets: [[{ a: 1 }]], rowsAffected: [1] });
    const serverError = Object.assign(new Error("Invalid object name 'nope'."), { number: 208 });
    const req2 = makeRequest({ error: serverError });
    const probe = makeProbeRequest({ tc: 0 });
    const batchPool = makeBatchPool([req1, req2, probe]);
    mssqlPoolCtor.mockReturnValueOnce(batchPool);

    const script = "SELECT 1\nGO\nSELECT 2\nGO\nSELECT 3";
    await connector.executeSQL(script, {}).catch((e) => e);

    expect(req1.batch).toHaveBeenCalledTimes(1);
    expect(req2.batch).toHaveBeenCalledTimes(1);
    const requestsSent: any[] = [req1, req2, probe];
    const batchedSql = requestsSent.flatMap((req) =>
      req.batch.mock.calls.map((call: any[]) => call[0])
    );
    expect(batchedSql).not.toContain("SELECT 3");
  });

  // When the very first batch fails, there is no prior output at all: the
  // partial result must be an empty result set, not undefined or a guess.
  it("reports an empty partial result and failedBatch 1 when the first batch fails", async () => {
    const connector = await connectedConnector();
    // No `number`: irrelevant here since the very first batch fails, before
    // any prior output could exist to lose - the probe has its own tests below.
    const req1 = makeRequest({ error: new Error("Divide by zero error encountered.") });
    const batchPool = makeBatchPool([req1]);
    mssqlPoolCtor.mockReturnValueOnce(batchPool);

    const script = "SELECT 1\nGO\nSELECT 2";
    const error: any = await connector.executeSQL(script, {}).catch((e) => e);

    expect(isBatchFailure(error)).toBe(true);
    expect(error.failedBatch).toBe(1);
    expect(error.partialResult.resultSets).toEqual([]);
  });

  // `GO <n>` repeats a single batch on the same session. A failure on a later
  // repeat must be named by run number, and the earlier successful run's
  // output must survive in the partial result.
  it("names the failing run for a GO n repeat and keeps the earlier run's output", async () => {
    const connector = await connectedConnector();
    const req1 = makeRequest({ recordsets: [[{ n: 1 }]], rowsAffected: [1] });
    // No `number`: this test is about the "(run N of M)" message text; the
    // structured `failedRun`/`totalRuns` fields get their own tests below.
    const req2 = makeRequest({ error: new Error("Arithmetic overflow error.") });
    const batchPool = makeBatchPool([req1, req2]);
    mssqlPoolCtor.mockReturnValueOnce(batchPool);

    const script = "SELECT 1\nGO 3";
    const error: any = await connector.executeSQL(script, {}).catch((e) => e);

    expect(isBatchFailure(error)).toBe(true);
    expect(error.message).toContain("(run 2 of 3)");
    expect(error.partialResult.resultSets).toHaveLength(1);
    expect(error.partialResult.resultSets[0].rows).toEqual([{ n: 1 }]);
  });

  // A failure opening the private batch pool happens before any batch runs at
  // all, so it is not a batch failure (there is no batch index to report) -
  // it must surface as the plain "Failed to execute query" wrapper. Nothing
  // ever reaches the inner per-batch `catch`, so whether the connect() error
  // carries a `number` is not a meaningful question here.
  it("wraps a batch pool connect() failure as a plain error, not a batch failure", async () => {
    const connector = await connectedConnector();
    const batchPool = {
      connect: vi.fn().mockRejectedValue(new Error("ECONNREFUSED")),
      request: vi.fn(),
      close: vi.fn().mockResolvedValue(undefined),
    };
    mssqlPoolCtor.mockReturnValueOnce(batchPool);

    const script = "SELECT 1\nGO\nSELECT 2";
    const error: any = await connector.executeSQL(script, {}).catch((e) => e);

    expect(isBatchFailure(error)).toBe(false);
    expect(error.message).toMatch(/^Failed to execute query:/);
    expect(batchPool.request).not.toHaveBeenCalled();
  });

  // The private batch pool is per-call state (see the class comment on
  // executeBatches): whatever else goes wrong, it must not be left open.
  // None of these stand-in errors carry a `number`, so none of them trigger
  // the post-failure @@TRANCOUNT probe - each batchPool above is sized for
  // exactly the requests it will receive.
  it("closes the batch pool in every failing scenario", async () => {
    const scenarios: Array<{ script: string; batchPool: any }> = [];

    {
      const req1 = makeRequest({ recordsets: [[{ a: 1 }]], rowsAffected: [1] });
      const req2 = makeRequest({ error: new Error("mid-script failure") });
      scenarios.push({
        script: "SELECT 1\nGO\nSELECT 2\nGO\nSELECT 3",
        batchPool: makeBatchPool([req1, req2]),
      });
    }
    {
      const req1 = makeRequest({ error: new Error("failure in first batch") });
      scenarios.push({
        script: "SELECT 1\nGO\nSELECT 2",
        batchPool: makeBatchPool([req1]),
      });
    }
    {
      const req1 = makeRequest({ recordsets: [[{ n: 1 }]], rowsAffected: [1] });
      const req2 = makeRequest({ error: new Error("failure on second GO run") });
      scenarios.push({
        script: "SELECT 1\nGO 3",
        batchPool: makeBatchPool([req1, req2]),
      });
    }
    {
      scenarios.push({
        script: "SELECT 1\nGO\nSELECT 2",
        batchPool: {
          connect: vi.fn().mockRejectedValue(new Error("ECONNREFUSED")),
          request: vi.fn(),
          close: vi.fn().mockResolvedValue(undefined),
        },
      });
    }

    for (const scenario of scenarios) {
      const connector = await connectedConnector();
      mssqlPoolCtor.mockReturnValueOnce(scenario.batchPool);

      await expect(connector.executeSQL(scenario.script, {})).rejects.toThrow();
      expect(scenario.batchPool.close).toHaveBeenCalledTimes(1);
    }
  });

  // An info message (e.g. SET STATISTICS output) emitted by an earlier,
  // successful batch must not be lost when a later batch in the same script
  // fails - it belongs to the partial result along with that batch's rows.
  it("keeps an info message from an earlier batch in the partial result", async () => {
    const connector = await connectedConnector();
    const req1 = makeRequest({ recordsets: [[{ a: 1 }]], rowsAffected: [1] }, [
      { message: "Table 'Foo'. Scan count 1, logical reads 3." },
    ]);
    // No `number`: this test is about message propagation, not the probe.
    const req2 = makeRequest({ error: new Error("Invalid column name 'bar'.") });
    const batchPool = makeBatchPool([req1, req2]);
    mssqlPoolCtor.mockReturnValueOnce(batchPool);

    const script = "SELECT 1\nGO\nSELECT 2\nGO\nSELECT 3";
    const error: any = await connector.executeSQL(script, {}).catch((e) => e);

    expect(isBatchFailure(error)).toBe(true);
    expect(error.partialResult.messages).toEqual([
      expect.objectContaining({ text: "Table 'Foo'. Scan count 1, logical reads 3." }),
    ]);
  });

  // An info message the *failing* batch itself emitted before its error is not
  // "earlier batch" output - it comes from the same request, mid-execution -
  // but it must survive the same way: the mock's `.batch()` fires queued info
  // callbacks before it throws, exactly like the real driver.
  it("keeps an info message the failing batch emitted before its own error", async () => {
    const connector = await connectedConnector();
    const req1 = makeRequest({ recordsets: [[{ a: 1 }]], rowsAffected: [1] });
    const req2 = makeRequest({ error: new Error("Invalid column name 'bar'.") }, [
      { message: "Table 'Bar'. Scan count 1, logical reads 2." },
    ]);
    const batchPool = makeBatchPool([req1, req2]);
    mssqlPoolCtor.mockReturnValueOnce(batchPool);

    const script = "SELECT 1\nGO\nSELECT 2\nGO\nSELECT 3";
    const error: any = await connector.executeSQL(script, {}).catch((e) => e);

    expect(isBatchFailure(error)).toBe(true);
    expect(error.partialResult.messages).toEqual([
      expect.objectContaining({ text: "Table 'Bar'. Scan count 1, logical reads 2." }),
    ]);
  });

  // A driver error carrying a numeric `number` is one the server itself
  // reported (as opposed to a timeout or a dropped socket), so the connector
  // asks the same session whether a transaction is still open before closing
  // it. When the probe finds one, the field says so.
  it("records openTransactionRolledBack=true when the post-failure probe finds an open transaction", async () => {
    const connector = await connectedConnector();
    const req1 = makeRequest({ recordsets: [[{ a: 1 }]], rowsAffected: [1] });
    const serverError = Object.assign(new Error("Invalid object name"), { number: 208 });
    const req2 = makeRequest({ error: serverError });
    const probe = makeProbeRequest({ tc: 1 });
    const batchPool = makeBatchPool([req1, req2, probe]);
    mssqlPoolCtor.mockReturnValueOnce(batchPool);

    const script = "SELECT 1\nGO\nSELECT 2\nGO\nSELECT 3";
    const error: any = await connector.executeSQL(script, {}).catch((e) => e);

    expect(isBatchFailure(error)).toBe(true);
    expect(error.openTransactionRolledBack).toBe(true);
    expect(probe.batch).toHaveBeenCalledWith("SELECT @@TRANCOUNT AS tc");
  });

  // Same server-reported error, but the probe reports no open transaction
  // (@@TRANCOUNT = 0): the field must say false, not be left absent.
  it("records openTransactionRolledBack=false when the post-failure probe finds no open transaction", async () => {
    const connector = await connectedConnector();
    const req1 = makeRequest({ recordsets: [[{ a: 1 }]], rowsAffected: [1] });
    const serverError = Object.assign(new Error("Invalid object name"), { number: 208 });
    const req2 = makeRequest({ error: serverError });
    const probe = makeProbeRequest({ tc: 0 });
    const batchPool = makeBatchPool([req1, req2, probe]);
    mssqlPoolCtor.mockReturnValueOnce(batchPool);

    const script = "SELECT 1\nGO\nSELECT 2\nGO\nSELECT 3";
    const error: any = await connector.executeSQL(script, {}).catch((e) => e);

    expect(isBatchFailure(error)).toBe(true);
    expect(error.openTransactionRolledBack).toBe(false);
    expect(probe.batch).toHaveBeenCalledWith("SELECT @@TRANCOUNT AS tc");
  });

  // The probe itself is just another request on a session that has already
  // failed once - it can fail too. `hasOpenTransaction` answers "unknown" by
  // returning undefined, and `batchFailure` must not turn that into a false
  // claim: the field is omitted entirely rather than set to a guessed value.
  it("omits openTransactionRolledBack when the post-failure probe itself fails", async () => {
    const connector = await connectedConnector();
    const req1 = makeRequest({ recordsets: [[{ a: 1 }]], rowsAffected: [1] });
    const serverError = Object.assign(new Error("Invalid object name"), { number: 208 });
    const req2 = makeRequest({ error: serverError });
    const probe = makeProbeRequest({ error: new Error("connection reset") });
    const batchPool = makeBatchPool([req1, req2, probe]);
    mssqlPoolCtor.mockReturnValueOnce(batchPool);

    const script = "SELECT 1\nGO\nSELECT 2\nGO\nSELECT 3";
    const error: any = await connector.executeSQL(script, {}).catch((e) => e);

    expect(isBatchFailure(error)).toBe(true);
    expect(error.openTransactionRolledBack).toBeUndefined();
    expect("openTransactionRolledBack" in error).toBe(false);
  });

  // A timeout or a dropped socket has no `number` from the server - probing
  // that session could hang for the whole request timeout, so the connector
  // must skip the probe entirely rather than attempt it.
  it("skips the transaction probe when the driver error carries no server-reported number", async () => {
    const connector = await connectedConnector();
    const req1 = makeRequest({ recordsets: [[{ a: 1 }]], rowsAffected: [1] });
    const timeoutError = Object.assign(new Error("timeout"), { code: "ETIMEOUT" });
    const req2 = makeRequest({ error: timeoutError });
    const batchPool = makeBatchPool([req1, req2]);
    mssqlPoolCtor.mockReturnValueOnce(batchPool);

    const script = "SELECT 1\nGO\nSELECT 2\nGO\nSELECT 3";
    const error: any = await connector.executeSQL(script, {}).catch((e) => e);

    expect(isBatchFailure(error)).toBe(true);
    // Only two requests were ever handed out: req1's batch and req2's failing
    // batch. A third `.request()` call would mean the probe ran anyway.
    expect(batchPool.request).toHaveBeenCalledTimes(2);
    expect(error.openTransactionRolledBack).toBeUndefined();
    expect("openTransactionRolledBack" in error).toBe(false);
  });

  // `GO <n>` names the failing run in the message (tested above); the same
  // information must also be available as structured fields for callers that
  // do not want to parse the message text.
  it("reports failedRun and totalRuns when a GO n repeat fails on a later run", async () => {
    const connector = await connectedConnector();
    const req1 = makeRequest({ recordsets: [[{ n: 1 }]], rowsAffected: [1] });
    const req2 = makeRequest({ error: new Error("Arithmetic overflow error.") });
    const batchPool = makeBatchPool([req1, req2]);
    mssqlPoolCtor.mockReturnValueOnce(batchPool);

    const script = "SELECT 1\nGO 3";
    const error: any = await connector.executeSQL(script, {}).catch((e) => e);

    expect(isBatchFailure(error)).toBe(true);
    expect(error.failedRun).toBe(2);
    expect(error.totalRuns).toBe(3);
  });

  // A batch with no `GO <n>` repeat count has no run to name: the fields must
  // be absent, not zero or one - present-but-meaningless would be worse than
  // missing.
  it("omits failedRun and totalRuns when the failing batch has no repeat count", async () => {
    const connector = await connectedConnector();
    const req1 = makeRequest({ error: new Error("boom") });
    const batchPool = makeBatchPool([req1]);
    mssqlPoolCtor.mockReturnValueOnce(batchPool);

    const script = "SELECT 1\nGO\nSELECT 2";
    const error: any = await connector.executeSQL(script, {}).catch((e) => e);

    expect(isBatchFailure(error)).toBe(true);
    expect(error.failedRun).toBeUndefined();
    expect(error.totalRuns).toBeUndefined();
    expect("failedRun" in error).toBe(false);
    expect("totalRuns" in error).toBe(false);
  });

  // The message and the partial result both summarize the original failure;
  // `cause` is what lets a caller inspect the raw driver error itself (e.g.
  // its `number`, `lineNumber`, or `precedingErrors`) rather than only its
  // formatted text.
  it("carries the original driver error as `cause`", async () => {
    const connector = await connectedConnector();
    const driverError = new Error("Invalid object name 'nope'.");
    const req1 = makeRequest({ error: driverError });
    const batchPool = makeBatchPool([req1]);
    mssqlPoolCtor.mockReturnValueOnce(batchPool);

    const script = "SELECT 1\nGO\nSELECT 2";
    const error: any = await connector.executeSQL(script, {}).catch((e) => e);

    expect(isBatchFailure(error)).toBe(true);
    expect(error.cause).toBe(driverError);
  });

  // `finally { await closeQuietly(() => batchPool.close()); }` exists exactly
  // for this: a `close()` that itself rejects must not replace the batch
  // failure in flight, or the output of the batches that ran before it would
  // vanish along with the more useful error.
  it("still reports the batch failure when closing the pool afterwards also fails", async () => {
    const connector = await connectedConnector();
    const req1 = makeRequest({ recordsets: [[{ a: 1 }]], rowsAffected: [1] });
    const req2 = makeRequest({ error: new Error("boom") });
    const batchPool = makeBatchPool([req1, req2]);
    batchPool.close = vi.fn().mockRejectedValue(new Error("close failed"));
    mssqlPoolCtor.mockReturnValueOnce(batchPool);

    const script = "SELECT 1\nGO\nSELECT 2\nGO\nSELECT 3";
    const error: any = await connector.executeSQL(script, {}).catch((e) => e);

    expect(isBatchFailure(error)).toBe(true);
    expect(error.partialResult.resultSets).toHaveLength(1);
    expect(error.partialResult.resultSets[0].rows).toEqual([{ a: 1 }]);
  });
});

describe("SQL Server GO batches column handling", () => {
  beforeEach(() => {
    mssqlPoolCtor.mockReset();
  });

  // Keeps the GO path aligned with #485: arrayRowMode lets buildResultSets
  // suffix repeated column names instead of node-mssql collapsing them.
  it("uses arrayRowMode on GO batches so repeated column names are kept", async () => {
    const connector = await connectedConnector();
    const recordset = Object.assign([[1, 2]], {
      columns: [{ name: "n" }, { name: "n" }],
    });
    const req1 = makeRequest({ recordsets: [recordset], rowsAffected: [1] });
    const req2 = makeRequest({ recordsets: [[{ ok: 1 }]], rowsAffected: [1] });
    mssqlPoolCtor.mockReturnValueOnce(makeBatchPool([req1, req2]));

    const result = await connector.executeSQL("SELECT 1 AS n, 2 AS n\nGO\nSELECT 1 AS ok", {});

    expect((req1 as { arrayRowMode?: boolean }).arrayRowMode).toBe(true);
    expect((req2 as { arrayRowMode?: boolean }).arrayRowMode).toBe(true);
    expect(result.resultSets[0].rows).toEqual([Object.assign(Object.create(null), { n: 1, n_1: 2 })]);
  });
});

/**
 * With `maxRows` set, a batch is rewritten statement by statement to cap what
 * each SELECT returns. These tests pin what reaches the driver and what comes
 * back, on the same mocked `mssql` as above.
 */
describe("SQL Server batches under maxRows", () => {
  beforeEach(() => {
    mssqlPoolCtor.mockReset();
  });

  // CRLF, indentation and a blank line on purpose: a reassembled batch loses them.
  const PROCEDURE = [
    "CREATE PROCEDURE dbo.p AS",
    "BEGIN",
    "    SET NOCOUNT ON;",
    "",
    "    SELECT * FROM dbo.t;",
    "END",
  ].join("\r\n");

  // A module body lands in sys.sql_modules exactly as sent, so a batch with
  // nothing to cap must not be reassembled on the way.
  it("sends a GO batch with nothing to cap as written", async () => {
    const connector = await connectedConnector();
    const req1 = makeRequest({ recordsets: [], rowsAffected: [] });
    const req2 = makeRequest({ recordsets: [[{ done: 1 }]], rowsAffected: [1] });
    mssqlPoolCtor.mockReturnValueOnce(makeBatchPool([req1, req2]));

    await connector.executeSQL(`${PROCEDURE}\r\nGO\r\nSELECT 1 AS done`, { maxRows: 1000 });

    expect(req1.batch.mock.calls[0][0]).toContain(PROCEDURE);
  });

  // Same rule without a separator: the plain path shares the rewrite.
  it("sends a plain batch with nothing to cap as written", async () => {
    const query = vi.fn().mockResolvedValue({ recordsets: [], rowsAffected: [] });
    mssqlPoolCtor.mockReturnValueOnce({
      connect: vi.fn().mockResolvedValue(undefined),
      request: () => ({ on: vi.fn(), query }),
    });
    const connector = new SQLServerConnector();
    await connector.connect(DSN);

    await connector.executeSQL(PROCEDURE, { maxRows: 1000 });

    expect(query).toHaveBeenCalledWith(PROCEDURE);
  });

  // The GO path caps a batch the way the plain path does: every SELECT in it,
  // not only the first, and each result set is trimmed and flagged on its own.
  it("caps every SELECT of a GO batch and flags each result set separately", async () => {
    const connector = await connectedConnector();
    const three = (column: string) => [1, 2, 3].map((value) => ({ [column]: value }));
    const req1 = makeRequest({ recordsets: [three("a"), three("b")], rowsAffected: [3, 3] });
    const req2 = makeRequest({ recordsets: [[{ c: 1 }]], rowsAffected: [1] });
    mssqlPoolCtor.mockReturnValueOnce(makeBatchPool([req1, req2]));

    const result = await connector.executeSQL(
      "SELECT a FROM t1; SELECT b FROM t2\nGO\nSELECT TOP 1 c FROM t3",
      { maxRows: 2 }
    );

    // Both statements of batch 1 went out with the probe cap, maxRows + 1.
    expect(req1.batch.mock.calls[0][0].match(/\bTOP\s+3\b/gi)).toHaveLength(2);
    expect(result.resultSets.map((set) => [set.rowCount, set.truncated])).toEqual([
      [2, true],
      [2, true],
      [1, undefined],
    ]);
  });
});
