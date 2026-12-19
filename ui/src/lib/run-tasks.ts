import type { JobRun, RunTask } from "./api/types";

/** The type of a task as words, for example "spark python" for `spark_python_task`. */
export function taskType(task: RunTask): string {
  const field = Object.keys(task).find((key) => key.endsWith("_task") && task[key]);
  return field ? field.replace(/_task$/, "").replaceAll("_", " ") : "-";
}

/** Whether a repair has something to do: the run ended, and not with a success. */
export function canRepair(run: JobRun | undefined): boolean {
  const { life_cycle_state: lifeCycle, result_state: result } = run?.state ?? {};
  return ["TERMINATED", "INTERNAL_ERROR"].includes(lifeCycle ?? "") && !["SUCCESS", "EXCLUDED"].includes(result ?? "");
}
