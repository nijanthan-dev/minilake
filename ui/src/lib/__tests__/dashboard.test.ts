import { describe, expect, it } from "vitest";

import { datasetsOf, newDashboard } from "../dashboard";
import { libraryName, parseLibrary } from "../libraries";
import { canRepair, taskType } from "../run-tasks";

describe("dashboards", () => {
  it("read the datasets of both text forms", () => {
    const text = JSON.stringify({
      datasets: [{ name: "a", displayName: "Sales", queryLines: ["SELECT 1\n", "AS n"] }, { query: "SELECT 2" }],
    });
    expect(datasetsOf(text)).toEqual([
      { name: "a", title: "Sales", sql: "SELECT 1\nAS n" },
      { name: "1", title: "Dataset 2", sql: "SELECT 2" },
    ]);
    expect(datasetsOf(newDashboard("SELECT 3"))[0].sql).toBe("SELECT 3");
    expect([datasetsOf("no json"), datasetsOf(undefined), datasetsOf('{"datasets": 1}')]).toEqual([[], [], []]);
  });
});

describe("libraries", () => {
  it("find the kind from the text", () => {
    expect(parseLibrary(" six==1.17.0 ")).toEqual({ pypi: { package: "six==1.17.0" } });
    expect(parseLibrary("/Volumes/a/b/c/x.whl")).toEqual({ whl: "/Volumes/a/b/c/x.whl" });
    expect(["six", "/Volumes/x.jar"].map((text) => libraryName(parseLibrary(text)))).toEqual(["six", "/Volumes/x.jar"]);
  });
});

describe("runs", () => {
  it("name the type of a task, and know what a repair can run", () => {
    expect(taskType({ task_key: "a", for_each_task: { inputs: "[1]" } })).toBe("for each");
    expect(taskType({ task_key: "a" })).toBe("-");
    const run = (life_cycle_state: string, result_state?: string) => ({
      run_id: 1,
      state: { life_cycle_state, result_state },
    });
    expect(canRepair(run("TERMINATED", "FAILED"))).toBe(true);
    expect(canRepair(run("TERMINATED", "SUCCESS"))).toBe(false);
    expect(canRepair(run("RUNNING"))).toBe(false);
  });
});
