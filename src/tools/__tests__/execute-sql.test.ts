import { describe, it, expect, vi, beforeEach, afterEach } from 'vitest';
import { createExecuteSqlToolHandler } from '../execute-sql.js';
import { ConnectorManager } from '../../connectors/manager.js';
import { getToolRegistry } from '../registry.js';
import { batchFailure } from '../../connectors/batch-failure.js';
import type { Connector, ConnectorType, SQLResult } from '../../connectors/interface.js';

// Mock dependencies
vi.mock('../../connectors/manager.js');
vi.mock('../registry.js');

// Mock connector for testing
const createMockConnector = (id: ConnectorType = 'sqlite', sourceId: string = 'default'): Connector => ({
  id,
  name: 'Mock Connector',
  getId: () => sourceId,
  dsnParser: {} as any,
  connect: vi.fn(),
  disconnect: vi.fn(),
  clone: vi.fn(),
  getSchemas: vi.fn(),
  getTables: vi.fn(),
  tableExists: vi.fn(),
  getTableSchema: vi.fn(),
  getTableIndexes: vi.fn(),
  getStoredProcedures: vi.fn(),
  getStoredProcedureDetail: vi.fn(),
  executeSQL: vi.fn(),
});

// Helper function to parse tool response
const parseToolResponse = (response: any) => {
  return JSON.parse(response.content[0].text);
};

describe('execute-sql tool', () => {
  let mockConnector: Connector;
  const mockGetCurrentConnector = vi.mocked(ConnectorManager.getCurrentConnector);
  const mockGetToolRegistry = vi.mocked(getToolRegistry);

  beforeEach(() => {
    mockConnector = createMockConnector('sqlite');
    mockGetCurrentConnector.mockReturnValue(mockConnector);

    // Mock tool registry to return empty config (no readonly, no max_rows)
    mockGetToolRegistry.mockReturnValue({
      getBuiltinToolConfig: vi.fn().mockReturnValue({}),
    } as any);
  });

  afterEach(() => {
    vi.clearAllMocks();
  });

  describe('basic execution', () => {
    it('should execute SELECT and return rows', async () => {
      const mockResult: SQLResult = {
        resultSets: [{ sql: 'SELECT * FROM users', rows: [{ id: 1, name: 'test' }], rowCount: 1 }],
      };
      vi.mocked(mockConnector.executeSQL).mockResolvedValue(mockResult);

      const handler = createExecuteSqlToolHandler('test_source');
      const result = await handler({ sql: 'SELECT * FROM users' }, null);
      const parsedResult = parseToolResponse(result);

      expect(parsedResult.success).toBe(true);
      expect(parsedResult.data.statements).toEqual([
        { sql: 'SELECT * FROM users', rows: [{ id: 1, name: 'test' }], count: 1 },
      ]);
      expect(mockConnector.executeSQL).toHaveBeenCalledWith('SELECT * FROM users', { readonly: false, maxRows: undefined });
    });

    it('should pass multi-statement SQL directly to connector', async () => {
      const mockResult: SQLResult = {
        resultSets: [
          { sql: 'SELECT * FROM users', rows: [{ id: 1 }], rowCount: 1 },
          { sql: 'SELECT * FROM roles', rows: [{ id: 2 }], rowCount: 1 },
        ],
      };
      vi.mocked(mockConnector.executeSQL).mockResolvedValue(mockResult);

      const sql = 'SELECT * FROM users; SELECT * FROM roles;';
      const handler = createExecuteSqlToolHandler('test_source');
      const result = await handler({ sql }, null);
      const parsedResult = parseToolResponse(result);

      expect(parsedResult.success).toBe(true);
      expect(parsedResult.data.statements).toEqual([
        { sql: 'SELECT * FROM users', rows: [{ id: 1 }], count: 1 },
        { sql: 'SELECT * FROM roles', rows: [{ id: 2 }], count: 1 },
      ]);
      expect(mockConnector.executeSQL).toHaveBeenCalledWith(sql, { readonly: false, maxRows: undefined });
    });

    it('should surface truncated: true when a result set was capped by max_rows', async () => {
      const mockResult: SQLResult = {
        resultSets: [
          { sql: 'SELECT * FROM users', rows: [{ id: 1 }, { id: 2 }], rowCount: 2, truncated: true },
        ],
      };
      vi.mocked(mockConnector.executeSQL).mockResolvedValue(mockResult);

      const handler = createExecuteSqlToolHandler('test_source');
      const result = await handler({ sql: 'SELECT * FROM users' }, null);
      const parsedResult = parseToolResponse(result);

      expect(parsedResult.success).toBe(true);
      expect(parsedResult.data.statements).toEqual([
        { sql: 'SELECT * FROM users', rows: [{ id: 1 }, { id: 2 }], count: 2, truncated: true },
      ]);
    });

    it('should handle execution errors', async () => {
      vi.mocked(mockConnector.executeSQL).mockRejectedValue(new Error('Database error'));

      const handler = createExecuteSqlToolHandler('test_source');
      const result = await handler({ sql: 'SELECT * FROM invalid_table' }, null);

      expect(result.isError).toBe(true);
      const parsedResult = parseToolResponse(result);
      expect(parsedResult.success).toBe(false);
      expect(parsedResult.error).toBe('Database error');
      expect(parsedResult.code).toBe('EXECUTION_ERROR');
    });

    // Wire a connector whose executeSQL fails with a network error, plus the
    // source config the connection-error classifier looks up for it.
    const mockUnreachable = (sourceId: string, sourceConfig: unknown) => {
      const econn: any = new Error('connect ECONNREFUSED 127.0.0.1:5432');
      econn.code = 'ECONNREFUSED';
      mockGetCurrentConnector.mockReturnValue({
        id: 'postgres',
        getId: () => sourceId,
        executeSQL: vi.fn().mockRejectedValue(econn),
      } as any);
      vi.mocked(ConnectorManager.getSourceConfig).mockReturnValue(sourceConfig as any);
      vi.mocked(ConnectorManager.ensureConnected).mockResolvedValue(undefined as any);
    };

    it('returns SOURCE_UNREACHABLE when the connector throws a network error', async () => {
      mockUnreachable('prod', { id: 'prod', type: 'postgres' });

      const handler = createExecuteSqlToolHandler('prod');
      const res: any = await handler({ sql: 'SELECT 1' }, {});
      const payload = parseToolResponse(res);

      expect(res.isError).toBe(true);
      expect(payload.code).toBe('SOURCE_UNREACHABLE');
      expect(payload.details.source_id).toBe('prod');
    });

    it('falls through to EXECUTION_ERROR when the source config is null', async () => {
      mockUnreachable('prod', null);

      const handler = createExecuteSqlToolHandler('prod');
      const res: any = await handler({ sql: 'SELECT 1' }, {});
      const payload = parseToolResponse(res);

      expect(res.isError).toBe(true);
      expect(payload.code).toBe('EXECUTION_ERROR');
    });

    it('uses the display source id "default" in single-source mode', async () => {
      mockUnreachable('default', { type: 'postgres' });

      const handler = createExecuteSqlToolHandler();
      const res: any = await handler({ sql: 'SELECT 1' }, {});
      const payload = parseToolResponse(res);

      expect(res.isError).toBe(true);
      expect(payload.code).toBe('SOURCE_UNREACHABLE');
      expect(payload.details.source_id).toBe('default');
    });
  });

  describe('batch failure partial results', () => {
    it('surfaces partial statements and messages from a failed GO batch', async () => {
      const partialResult: SQLResult = {
        resultSets: [
          { sql: 'SELECT 1', rows: [{ id: 1 }], rowCount: 1 },
          { sql: 'SELECT 2', rows: [{ id: 2 }], rowCount: 1 },
        ],
        messages: [{ text: 'batch 1 notice' }],
      };
      vi.mocked(mockConnector.executeSQL).mockRejectedValue(
        batchFailure('Failed to execute query: batch 2 of 3: server error', partialResult, 2, 3)
      );

      const handler = createExecuteSqlToolHandler('test_source');
      const result: any = await handler({ sql: 'SELECT 1\nGO\nBAD\nGO\nSELECT 3' }, null);
      const parsedResult = parseToolResponse(result);

      expect(result.isError).toBe(true);
      expect(parsedResult.code).toBe('EXECUTION_ERROR');
      expect(parsedResult.error).toBe('Failed to execute query: batch 2 of 3: server error');
      expect(parsedResult.details.statements).toEqual([
        { sql: 'SELECT 1', rows: [{ id: 1 }], count: 1 },
        { sql: 'SELECT 2', rows: [{ id: 2 }], count: 1 },
      ]);
      expect(parsedResult.details.messages).toEqual([{ text: 'batch 1 notice' }]);
      expect(parsedResult.details.failed_batch).toBe(2);
      expect(parsedResult.details.total_batches).toBe(3);
      expect(parsedResult.details.source_id).toBe('test_source');
    });

    it('handles a batch failure with no completed batches', async () => {
      const partialResult: SQLResult = { resultSets: [] };
      vi.mocked(mockConnector.executeSQL).mockRejectedValue(
        batchFailure('Failed to execute query: batch 1 of 2: server error', partialResult, 1, 2)
      );

      const handler = createExecuteSqlToolHandler('test_source');
      const result: any = await handler({ sql: 'BAD\nGO\nSELECT 1' }, null);
      const parsedResult = parseToolResponse(result);

      expect(result.isError).toBe(true);
      expect(parsedResult.details.statements).toEqual([]);
      expect(parsedResult.details.failed_batch).toBe(1);
      expect('messages' in parsedResult.details).toBe(false);
    });

    it('does not attach batch-failure details for a plain execution error', async () => {
      vi.mocked(mockConnector.executeSQL).mockRejectedValue(new Error('Database error'));

      const handler = createExecuteSqlToolHandler('test_source');
      const result: any = await handler({ sql: 'SELECT * FROM invalid_table' }, null);
      const parsedResult = parseToolResponse(result);

      expect(result.isError).toBe(true);
      expect(parsedResult.code).toBe('EXECUTION_ERROR');
      expect(parsedResult.error).toBe('Database error');
      expect(parsedResult.details).toBeUndefined();
    });

    it('includes failed_run/total_runs when the failing batch is a GO <n> run', async () => {
      const partialResult: SQLResult = { resultSets: [] };
      vi.mocked(mockConnector.executeSQL).mockRejectedValue(
        batchFailure('Failed to execute query: batch 1 of 1, run 2 of 5: server error', partialResult, 1, 1, {
          failedRun: 2,
          totalRuns: 5,
        })
      );

      const handler = createExecuteSqlToolHandler('test_source');
      const result: any = await handler({ sql: 'BAD\nGO 5' }, null);
      const parsedResult = parseToolResponse(result);

      expect(parsedResult.details.failed_run).toBe(2);
      expect(parsedResult.details.total_runs).toBe(5);
    });

    it('omits failed_run/total_runs when the failing batch is not a GO <n> run', async () => {
      const partialResult: SQLResult = { resultSets: [] };
      vi.mocked(mockConnector.executeSQL).mockRejectedValue(
        batchFailure('Failed to execute query: batch 1 of 1: server error', partialResult, 1, 1)
      );

      const handler = createExecuteSqlToolHandler('test_source');
      const result: any = await handler({ sql: 'BAD' }, null);
      const parsedResult = parseToolResponse(result);

      expect('failed_run' in parsedResult.details).toBe(false);
      expect('total_runs' in parsedResult.details).toBe(false);
    });

    it('surfaces open_transaction_rolled_back: true', async () => {
      const partialResult: SQLResult = { resultSets: [] };
      vi.mocked(mockConnector.executeSQL).mockRejectedValue(
        batchFailure('Failed to execute query: batch 1 of 1: server error', partialResult, 1, 1, {
          openTransactionRolledBack: true,
        })
      );

      const handler = createExecuteSqlToolHandler('test_source');
      const result: any = await handler({ sql: 'BEGIN TRAN\nBAD' }, null);
      const parsedResult = parseToolResponse(result);

      expect(parsedResult.details.open_transaction_rolled_back).toBe(true);
    });

    it('surfaces open_transaction_rolled_back: false', async () => {
      const partialResult: SQLResult = { resultSets: [] };
      vi.mocked(mockConnector.executeSQL).mockRejectedValue(
        batchFailure('Failed to execute query: batch 1 of 1: server error', partialResult, 1, 1, {
          openTransactionRolledBack: false,
        })
      );

      const handler = createExecuteSqlToolHandler('test_source');
      const result: any = await handler({ sql: 'BAD' }, null);
      const parsedResult = parseToolResponse(result);

      expect(parsedResult.details.open_transaction_rolled_back).toBe(false);
    });

    it('omits open_transaction_rolled_back when it could not be checked', async () => {
      const partialResult: SQLResult = { resultSets: [] };
      vi.mocked(mockConnector.executeSQL).mockRejectedValue(
        batchFailure('Failed to execute query: batch 1 of 1: server error', partialResult, 1, 1)
      );

      const handler = createExecuteSqlToolHandler('test_source');
      const result: any = await handler({ sql: 'BAD' }, null);
      const parsedResult = parseToolResponse(result);

      expect('open_transaction_rolled_back' in parsedResult.details).toBe(false);
    });

    it('classifies a batch failure as EXECUTION_ERROR with partial output even when it also carries a network error code', async () => {
      // Pins the ordering in execute-sql.ts: isBatchFailure is checked before
      // tryClassifyConnectionError, so a batch failure's partial output is
      // never discarded in favor of a generic connection-error message - even
      // if the underlying error happens to carry a network `code`.
      const partialResult: SQLResult = {
        resultSets: [{ sql: 'SELECT 1', rows: [{ id: 1 }], rowCount: 1 }],
      };
      const failure = Object.assign(
        batchFailure('Failed to execute query: batch 2 of 3: server error', partialResult, 2, 3),
        { code: 'ECONNRESET' }
      );
      vi.mocked(mockConnector.executeSQL).mockRejectedValue(failure);
      // Explicit for this test: a neighboring describe block's mockReturnValue
      // is not reset by clearAllMocks, so pin the source type here rather than
      // relying on whatever the last describe block left behind.
      vi.mocked(ConnectorManager.getSourceConfig).mockReturnValue({ type: 'sqlserver' } as any);

      const handler = createExecuteSqlToolHandler('test_source');
      const result: any = await handler({ sql: 'SELECT 1\nGO\nBAD\nGO\nSELECT 3' }, null);
      const parsedResult = parseToolResponse(result);

      expect(result.isError).toBe(true);
      expect(parsedResult.code).toBe('EXECUTION_ERROR');
      expect(parsedResult.details.statements).toEqual([
        { sql: 'SELECT 1', rows: [{ id: 1 }], count: 1 },
      ]);
    });
  });

  describe('read-only mode enforcement', () => {
    // Statement-classification coverage (write keywords, comment stripping,
    // dialect-specific bypasses, ...) is pinned in
    // src/utils/__tests__/sql-access-policy.test.ts. These tests only prove
    // the handler wires into that policy.
    beforeEach(() => {
      // Set per-source readonly mode via tool registry (simulates TOML config)
      mockGetToolRegistry.mockReturnValue({
        getBuiltinToolConfig: vi.fn().mockReturnValue({ readonly: true }),
      } as any);
    });

    it('should allow SELECT statements', async () => {
      const mockResult: SQLResult = { resultSets: [{ rows: [{ id: 1 }], rowCount: 1 }] };
      vi.mocked(mockConnector.executeSQL).mockResolvedValue(mockResult);

      const handler = createExecuteSqlToolHandler('test_source');
      const result = await handler({ sql: 'SELECT * FROM users' }, null);
      const parsedResult = parseToolResponse(result);

      expect(parsedResult.success).toBe(true);
      expect(mockConnector.executeSQL).toHaveBeenCalledWith('SELECT * FROM users', { readonly: true, maxRows: undefined });
    });

    it.each([
      ['a write statement', "INSERT INTO users (name) VALUES ('test')"],
      ['a multi-statement containing a write', 'SELECT 1; DROP TABLE t'],
    ])('should reject %s', async (_, sql) => {
      const handler = createExecuteSqlToolHandler('test_source');
      const result = await handler({ sql }, null);

      expect(result.isError).toBe(true);
      const parsedResult = parseToolResponse(result);
      expect(parsedResult.code).toBe('READONLY_VIOLATION');
      expect(mockConnector.executeSQL).not.toHaveBeenCalled();
    });

    it('should forward the connector dialect to the classifier (MySQL conditional comment bypass)', async () => {
      const mysqlConnector = createMockConnector('mysql', 'mysql_source');
      mockGetCurrentConnector.mockReturnValue(mysqlConnector);

      const sql = 'SELECT 1; /*!50000 DROP TABLE users */';
      const handler = createExecuteSqlToolHandler('mysql_source');
      const result = await handler({ sql }, null);

      expect(parseToolResponse(result).code).toBe('READONLY_VIOLATION');
    });
  });

  describe('edge cases', () => {
    it.each([
      ['empty string', ''],
      ['only semicolons and whitespace', '   ;  ;  ; '],
    ])('should handle %s', async (_, sql) => {
      const mockResult: SQLResult = { resultSets: [{ rows: [], rowCount: 0 }] };
      vi.mocked(mockConnector.executeSQL).mockResolvedValue(mockResult);

      const handler = createExecuteSqlToolHandler('test_source');
      const result = await handler({ sql }, null);

      expect(parseToolResponse(result).success).toBe(true);
    });
  });
});
