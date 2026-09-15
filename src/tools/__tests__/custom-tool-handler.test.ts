import { describe, it, expect, vi, afterEach } from "vitest";
import { z } from "zod";
import {
  buildZodSchemaFromParameters,
  createCustomToolHandler,
} from "../custom-tool-handler.js";
import { ConnectorManager } from "../../connectors/manager.js";
import { batchFailure } from "../../connectors/batch-failure.js";
import type { CustomToolConfig, ParameterConfig } from "../../types/config.js";
import type { SQLResult } from "../../connectors/interface.js";

// Auto-mock the connector manager so we control connection/execution behavior
vi.mock("../../connectors/manager.js");

const param = (
  name: string,
  type: ParameterConfig["type"],
  extra: Partial<ParameterConfig> = {}
): ParameterConfig => ({ name, type, description: `${name} value`, ...extra });

const zodSchemaFor = (params: ParameterConfig[] | undefined) =>
  z.object(buildZodSchemaFromParameters(params));

describe("Custom Tool Handler", () => {
  describe("buildZodSchemaFromParameters", () => {
    it("should require a parameter without default or required=false", () => {
      const schema = zodSchemaFor([param("email", "string")]);
      expect(schema.safeParse({ email: "test@example.com" }).success).toBe(true);
      expect(schema.safeParse({}).success).toBe(false);
    });

    it.each([
      // [type, valid values, invalid values]
      ["integer", [123], [123.45 /* not an integer */, "123" /* wrong type */]],
      ["float", [123.45, 123 /* integers are valid floats */], ["123.45" /* wrong type */]],
      ["boolean", [true, false], ["true" /* wrong type */]],
      [
        "array",
        [[], [1, 2, 3], ["a", "b"]],
        ["not-array"],
      ],
    ] as const)("should build schema with %s parameter", (type, validValues, invalidValues) => {
      const schema = zodSchemaFor([param("value", type)]);

      for (const value of validValues) {
        expect(schema.safeParse({ value }).success).toBe(true);
      }
      for (const value of invalidValues) {
        expect(schema.safeParse({ value }).success).toBe(false);
      }
    });

    it.each([
      ["has default", { default: "pending" }],
      ["required=false", { required: false }],
    ])("should build schema with optional parameter (%s)", (_, extra) => {
      const schema = zodSchemaFor([param("status", "string", extra)]);

      expect(schema.safeParse({}).success).toBe(true); // Optional, so missing is ok
      expect(schema.safeParse({ status: "active" }).success).toBe(true);
    });

    it("should build schema with allowed_values for string", () => {
      const schema = zodSchemaFor([
        param("status", "string", { allowed_values: ["pending", "active", "completed"] }),
      ]);

      expect(schema.safeParse({ status: "pending" }).success).toBe(true);
      expect(schema.safeParse({ status: "active" }).success).toBe(true);
      expect(schema.safeParse({ status: "invalid" }).success).toBe(false);
    });

    it("should build schema with allowed_values for integer", () => {
      const schema = zodSchemaFor([param("priority", "integer", { allowed_values: [1, 2, 3] })]);

      expect(schema.safeParse({ priority: 1 }).success).toBe(true);
      expect(schema.safeParse({ priority: 2 }).success).toBe(true);
      expect(schema.safeParse({ priority: 4 }).success).toBe(false);
    });

    it.each([
      ["undefined parameters", undefined],
      ["empty parameters array", []],
    ])("should build empty schema for %s", (_, params) => {
      const schema = zodSchemaFor(params);
      expect(schema.safeParse({}).success).toBe(true);
    });
  });

  describe("createCustomToolHandler connection error classification", () => {
    afterEach(() => {
      vi.clearAllMocks();
    });

    it("returns SOURCE_UNREACHABLE (not a SQL error) when the connector throws a network error", async () => {
      const econn: any = new Error("connect ECONNREFUSED 127.0.0.1:5432");
      econn.code = "ECONNREFUSED";

      vi.mocked(ConnectorManager.ensureConnected).mockResolvedValue(undefined as any);
      vi.mocked(ConnectorManager.getCurrentConnector).mockReturnValue({
        id: "postgres",
        getId: () => "prod",
        executeSQL: vi.fn().mockRejectedValue(econn),
      } as any);
      vi.mocked(ConnectorManager.getSourceConfig).mockReturnValue({
        id: "prod",
        type: "postgres",
      } as any);

      const toolConfig: CustomToolConfig = {
        name: "get_user",
        source: "prod",
        description: "Get users",
        statement: "SELECT * FROM users",
      };

      const handler = createCustomToolHandler(toolConfig);
      const res: any = await handler({}, {});
      const payload = JSON.parse(res.content[0].text);

      expect(res.isError).toBe(true);
      expect(payload.code).toBe("SOURCE_UNREACHABLE");
      expect(payload.details.source_id).toBe(toolConfig.source);
      // Connection failures must NOT be augmented with SQL-context debugging info
      expect(payload.error).not.toContain("SQL:");
    });
  });

  describe("createCustomToolHandler batch failure partial results", () => {
    afterEach(() => {
      vi.clearAllMocks();
    });

    it("surfaces partial output with SQL context when the connector rejects with a batch failure", async () => {
      const partialResult: SQLResult = {
        resultSets: [{ sql: "SELECT 1", rows: [{ id: 1 }], rowCount: 1 }],
      };
      vi.mocked(ConnectorManager.ensureConnected).mockResolvedValue(undefined as any);
      vi.mocked(ConnectorManager.getCurrentConnector).mockReturnValue({
        id: "sqlserver",
        getId: () => "prod",
        executeSQL: vi
          .fn()
          .mockRejectedValue(
            batchFailure("Failed to execute query: batch 2 of 3: server error", partialResult, 2, 3)
          ),
      } as any);

      const toolConfig: CustomToolConfig = {
        name: "run_script",
        source: "prod",
        statement: "SELECT 1\nGO\nBAD\nGO\nSELECT 3",
      } as any;

      const handler = createCustomToolHandler(toolConfig);
      const res: any = await handler({}, {});
      const payload = JSON.parse(res.content[0].text);

      expect(res.isError).toBe(true);
      expect(payload.code).toBe("EXECUTION_ERROR");
      expect(payload.error).toContain("SQL: SELECT 1\nGO\nBAD\nGO\nSELECT 3");
      expect(payload.error).toContain("Parameters:");
      expect(payload.details.statements).toEqual([{ sql: "SELECT 1", rows: [{ id: 1 }], count: 1 }]);
      expect(payload.details.failed_batch).toBe(2);
      expect(payload.details.total_batches).toBe(3);
      expect(payload.details.source_id).toBe("prod");
    });

    it("does not attach batch-failure details for a plain execution error", async () => {
      vi.mocked(ConnectorManager.ensureConnected).mockResolvedValue(undefined as any);
      vi.mocked(ConnectorManager.getCurrentConnector).mockReturnValue({
        id: "sqlserver",
        getId: () => "prod",
        executeSQL: vi.fn().mockRejectedValue(new Error("Database error")),
      } as any);

      const toolConfig: CustomToolConfig = {
        name: "run_script",
        source: "prod",
        statement: "SELECT 1",
      } as any;

      const handler = createCustomToolHandler(toolConfig);
      const res: any = await handler({}, {});
      const payload = JSON.parse(res.content[0].text);

      expect(res.isError).toBe(true);
      expect(payload.code).toBe("EXECUTION_ERROR");
      expect(payload.details?.statements).toBeUndefined();
    });
  });
});
