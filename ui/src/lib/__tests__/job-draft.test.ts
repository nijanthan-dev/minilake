import { describe, expect, it } from "vitest";

import type { Job, JobTask } from "../api/types";
import { BLANK_TASK, isComplete, isOtherSource, toDrafts, toSettings } from "../job-draft";

/** A job as the server returns it: unset fields are null, and there are fields the form does not show. */
function jobWith(tasks: object[], settings: object = {}): Job {
  return { job_id: 1, settings: { name: "nightly", ...settings, tasks: tasks as JobTask[] } };
}

const python = {
  task_key: "load",
  notebook_task: null,
  spark_python_task: { python_file: "/Shared/load.py", parameters: ["--day", "1"] },
  sql_task: null,
  libraries: [{ maven: { coordinates: "a:b:1" } }],
  timeout_seconds: 60,
};

describe("toSettings", () => {
  it("creates a new job as a chain", () => {
    const drafts = [
      { ...BLANK_TASK, taskKey: " a ", path: " /a.py " },
      { ...BLANK_TASK, taskKey: "b", type: "sql_task" as const, path: "/b.sql", warehouseId: "w" },
    ];
    expect(toSettings(null, " job ", drafts)).toEqual({
      name: "job",
      tasks: [
        { task_key: "a", notebook_task: { notebook_path: "/a.py" } },
        { task_key: "b", sql_task: { warehouse_id: "w", file: { path: "/b.sql" } }, depends_on: [{ task_key: "a" }] },
      ],
    });
  });

  it("keeps the fields the form does not show", () => {
    const job = jobWith([python], { schedule: { cron: "0 0 * * *" }, parameters: [{ name: "p", default: "1" }] });
    expect(toSettings(job, "nightly", toDrafts(job))).toEqual({
      ...job.settings,
      // Null and absent are the same to the server.
      tasks: [{ ...python, notebook_task: undefined, sql_task: undefined }],
    });
  });

  it("drops only the field of the old type when the type changes", () => {
    const job = jobWith([python]);
    const [draft] = toDrafts(job);
    const { tasks } = toSettings(job, "nightly", [{ ...draft, type: "notebook_task", path: "/Shared/load" }]);
    expect(tasks).toEqual([
      {
        task_key: "load",
        notebook_task: { notebook_path: "/Shared/load" },
        libraries: python.libraries,
        timeout_seconds: 60,
      },
    ]);
  });

  it("keeps a graph, follows a renamed task and closes the gap of a removed one", () => {
    const task = (key: string, ...dependsOn: string[]) => ({
      task_key: key,
      notebook_task: { notebook_path: `/${key}` },
      depends_on: dependsOn.map((task_key) => ({ task_key, outcome: "true" })),
    });
    const job = jobWith([task("a"), task("b", "a"), task("c", "a"), task("d", "b", "c")]);
    const [a, , c, d] = toDrafts(job);
    const { tasks } = toSettings(job, "nightly", [
      { ...a, taskKey: "start" },
      c,
      d,
      { ...BLANK_TASK, taskKey: "e", path: "/e" },
    ]);
    expect(tasks?.map((item) => [item.task_key, item.depends_on?.map((dep) => dep.task_key)])).toEqual([
      ["start", undefined],
      ["c", ["start"]],
      ["d", ["start", "c"]],
      ["e", ["d"]],
    ]);
  });

  it("keeps a task the form cannot show until the user enters a path", () => {
    const job = jobWith([
      { task_key: "dbt", dbt_task: { commands: ["dbt run"] } },
      { task_key: "query", sql_task: { warehouse_id: "w", query: { query_id: "q" }, parameters: { p: "1" } } },
    ]);
    const drafts = toDrafts(job);
    expect(drafts.every(isOtherSource)).toBe(true);
    expect(drafts.every(isComplete)).toBe(true);
    expect(toSettings(job, "nightly", drafts)).toEqual(job.settings);

    const { tasks } = toSettings(job, "nightly", drafts.map((draft) => ({ ...draft, path: "/new" })));
    expect(tasks).toEqual([
      { task_key: "dbt", notebook_task: { notebook_path: "/new" } },
      { task_key: "query", sql_task: { warehouse_id: "w", parameters: { p: "1" }, file: { path: "/new" } } },
    ]);
  });
});

describe("isComplete", () => {
  it("needs a key, a path and, for SQL, a warehouse", () => {
    expect(isComplete(BLANK_TASK)).toBe(false);
    expect(isComplete({ ...BLANK_TASK, path: "/a" })).toBe(true);
    expect(isComplete({ ...BLANK_TASK, path: "/a", taskKey: " " })).toBe(false);
    expect(isComplete({ ...BLANK_TASK, path: "/a", type: "sql_task" })).toBe(false);
  });
});
