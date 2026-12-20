import { afterEach, describe, expect, it, vi } from "vitest";

import { deleteCatalog, deleteSchema, deleteTable, deleteVolume, getTable } from "../api/catalog";
import { nodeName, nodePrograms } from "../api/lineage";
import { getMonitor, listMonitorRefreshes } from "../api/monitors";
import { saveQuery } from "../api/saved-queries";

function stubFetch(...replies: [status: number, body: object][]) {
  const fetchStub = vi.fn<(url: string, init?: RequestInit) => Promise<Response>>(async () => {
    const [status, body] = replies.shift() ?? [200, {}];
    return new Response(JSON.stringify(body), { status });
  });
  vi.stubGlobal("fetch", fetchStub);
  return () => fetchStub.mock.calls.map(([url, init]) => `${init?.method} ${url.replace(/^\/api\/[\d.]+\//, "")}`);
}

afterEach(() => vi.unstubAllGlobals());

describe("catalog requests", () => {
  it("encode the name, so it cannot reach another object", async () => {
    const calls = stubFetch();
    await getTable("c.s.orders#old");
    await deleteTable("c.s.what?");
    await deleteVolume("c.s.50%");
    await deleteSchema("c", "a/b");
    await deleteCatalog("c#1");
    expect(calls()).toEqual([
      "GET unity-catalog/tables/c.s.orders%23old",
      "DELETE unity-catalog/tables/c.s.what%3F",
      "DELETE unity-catalog/volumes/c.s.50%25",
      "DELETE unity-catalog/schemas/c.a%2Fb",
      "DELETE unity-catalog/catalogs/c%231",
    ]);
  });
});

describe("saveQuery", () => {
  it("creates the query again when the saved one is gone", async () => {
    const calls = stubFetch([404, { error_code: "RESOURCE_DOES_NOT_EXIST", message: "gone" }], [200, { id: "new" }]);
    expect(await saveQuery("old", { query_text: "select 1" })).toEqual({ id: "new" });
    expect(calls()).toEqual(["PATCH sql/queries/old", "POST sql/queries"]);
  });

  it("reports every other error", async () => {
    const calls = stubFetch([500, { message: "broken" }]);
    await expect(saveQuery("old", { query_text: "select 1" })).rejects.toThrow("broken");
    expect(calls()).toEqual(["PATCH sql/queries/old"]);
  });
});

describe("monitors", () => {
  it("say null for a table without a monitor, and report every other error", async () => {
    const calls = stubFetch([404, { message: "none" }], [500, { message: "broken" }]);
    expect(await getMonitor("c.s.t")).toBeNull();
    await expect(getMonitor("c.s.t")).rejects.toThrow("broken");
    expect(calls()[0]).toBe("GET unity-catalog/tables/c.s.t/monitor");
  });

  it("list the newest refresh first", async () => {
    stubFetch([200, { refreshes: [{ refresh_id: 1 }, { refresh_id: 3 }, { refresh_id: 2 }] }]);
    expect((await listMonitorRefreshes("c.s.t")).map((refresh) => refresh.refresh_id)).toEqual([3, 2, 1]);
  });
});

describe("lineage nodes", () => {
  it("show a table, a path or only a program", () => {
    const tableInfo = { name: "t", catalog_name: "c", schema_name: "s", table_type: "TABLE" };
    expect(nodeName({ tableInfo })).toBe("c.s.t");
    expect(nodeName({ fileInfo: { path: "/data/in" } })).toBe("/data/in");
    expect(nodeName({ jobInfos: [{ job_id: "7" }] })).toBeNull();
    expect(nodePrograms({ jobInfos: [{ job_id: "7" }], pipelineInfos: [{ pipeline_id: "p" }] })).toEqual(["Job 7", "Pipeline p"]);
  });
});
