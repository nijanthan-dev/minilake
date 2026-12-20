import { describe, expect, it } from "vitest";

import {
  ACCESS,
  ALERTS,
  CATALOG_OBJECTS,
  POLICIES,
  PROJECTS,
  cellText,
  fieldOf,
  removeRequest,
  startRequest,
  titleOf,
} from "../record-kinds";

const kind = (id: string) => {
  const found = [...CATALOG_OBJECTS, ...ALERTS, ...ACCESS, ...POLICIES, ...PROJECTS].find((item) => item.id === id);
  if (!found) throw new Error(id);
  return found;
};

describe("record kinds", () => {
  it("delete by path, or with a body for the older APIs", () => {
    expect(removeRequest(kind("models"), { full_name: "main.a.b/c" })).toEqual([
      "/api/2.1/unity-catalog/models/main.a.b%2Fc",
      { method: "DELETE" },
    ]);
    expect(removeRequest(kind("pools"), { instance_pool_id: "p1" })).toEqual([
      "/api/2.0/instance-pools/delete",
      { method: "POST", body: { instance_pool_id: "p1" } },
    ]);
  });

  it("start a pipeline by its id", () => {
    expect(startRequest(kind("pipelines"), { pipeline_id: "p1" })).toEqual([
      "/api/2.0/pipelines/p1/updates",
      { method: "POST", body: {} },
    ]);
  });

  it("show nested fields and lists as text", () => {
    expect(fieldOf({ evaluation: { state: "OK" } }, "evaluation.state")).toBe("OK");
    expect(fieldOf({}, "evaluation.state")).toBeUndefined();
    expect(fieldOf({ latest_updates: [{ state: "COMPLETED" }] }, "latest_updates.0.state")).toBe("COMPLETED");
    expect(fieldOf({}, "latest_updates.0.state")).toBeUndefined();
    expect(cellText([{ display: "Ada" }, { display: "Bob" }])).toBe("Ada, Bob");
    expect(cellText({ team: "data" })).toBe('{"team":"data"}');
    expect([cellText([]), cellText(false), cellText("")]).toEqual(["[]", "false", "-"]);
    expect(titleOf(kind("tokens"), { token_id: "7", comment: "" })).toBe("7");
  });
});
