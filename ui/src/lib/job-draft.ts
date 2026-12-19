import type { Job, JobSettings, JobTask, TaskType } from "./api/types";

/** Form state for one task: flat, so the inputs stay controlled and simple. */
export interface TaskDraft {
  taskKey: string;
  type: TaskType;
  path: string;
  warehouseId: string;
  /** The task as the server returned it, so a save keeps the fields the form does not show. */
  original?: JobTask;
}

export const BLANK_TASK: TaskDraft = { taskKey: "main", type: "notebook_task", path: "", warehouseId: "" };

function toDraft(task: JobTask): TaskDraft {
  const draft = { ...BLANK_TASK, taskKey: task.task_key, original: task };
  if (task.spark_python_task) {
    return { ...draft, type: "spark_python_task", path: task.spark_python_task.python_file };
  }
  if (task.sql_task) {
    return {
      ...draft,
      type: "sql_task",
      path: task.sql_task.file?.path ?? "",
      warehouseId: task.sql_task.warehouse_id,
    };
  }
  return { ...draft, path: task.notebook_task?.notebook_path ?? "" };
}

/** Read an existing job back into draft form, so editing starts from the truth. */
export function toDrafts(job: Job | null): TaskDraft[] {
  const tasks = job?.settings?.tasks ?? [];
  return tasks.length === 0 ? [{ ...BLANK_TASK }] : tasks.map(toDraft);
}

/**
 * Whether the task runs something the form has no field for, for example `dbt_task` or
 * `sql_task.query`. A save keeps it as it is until the user enters a path.
 */
export function isOtherSource(draft: TaskDraft): boolean {
  if (!draft.original || draft.path.trim()) return false;
  const before = toDraft(draft.original);
  return !before.path && before.type === draft.type;
}

export function isComplete(draft: TaskDraft): boolean {
  if (!draft.taskKey.trim()) return false;
  if (isOtherSource(draft)) return true;
  if (!draft.path.trim()) return false;
  return draft.type !== "sql_task" || Boolean(draft.warehouseId);
}

/** The original task without its type fields (`notebook_task`, `dbt_task`, ...), except `keep`. */
function withoutOtherTypes(task: JobTask | undefined, keep: TaskType): Partial<JobTask> {
  return Object.fromEntries(Object.entries(task ?? {}).filter(([key]) => key === keep || !key.endsWith("_task")));
}

function toTask(draft: TaskDraft): JobTask {
  const taskKey = draft.taskKey.trim();
  if (draft.original && isOtherSource(draft)) return { ...draft.original, task_key: taskKey };

  const task: JobTask = { ...withoutOtherTypes(draft.original, draft.type), task_key: taskKey };
  const path = draft.path.trim();
  switch (draft.type) {
    case "spark_python_task":
      task.spark_python_task = { ...task.spark_python_task, python_file: path };
      break;
    case "sql_task":
      task.sql_task = {
        ...task.sql_task,
        warehouse_id: draft.warehouseId,
        file: { ...task.sql_task?.file, path },
        // A file replaces the saved query or alert that the task ran before.
        query: undefined,
        alert: undefined,
      };
      break;
    default:
      task.notebook_task = { ...task.notebook_task, notebook_path: path };
  }
  return task;
}

/**
 * Build the complete settings for a create or a reset.
 *
 * A new task runs after the one above it. An existing task keeps its dependencies: they
 * follow a renamed task, and a removed task hands over its own dependencies.
 */
export function toSettings(job: Job | null, name: string, drafts: TaskDraft[]): JobSettings {
  const originals = new Map((job?.settings?.tasks ?? []).map((task) => [task.task_key, task]));
  const currentKeys = new Map(
    drafts.flatMap((draft) => (draft.original ? [[draft.original.task_key, draft.taskKey.trim()] as const] : [])),
  );

  function dependencies(task: JobTask, seen: string[] = []): NonNullable<JobTask["depends_on"]> {
    return (task.depends_on ?? []).flatMap((dependency) => {
      const key = currentKeys.get(dependency.task_key);
      if (key !== undefined) return [{ ...dependency, task_key: key }];
      const removed = originals.get(dependency.task_key);
      if (!removed || seen.includes(dependency.task_key)) return [];
      return dependencies(removed, [...seen, dependency.task_key]);
    });
  }

  const tasks = drafts.map((draft, index) => {
    const task = toTask(draft);
    if (draft.original) {
      const kept = dependencies(draft.original);
      if (kept.length > 0) task.depends_on = [...new Map(kept.map((item) => [item.task_key, item])).values()];
      else delete task.depends_on;
    } else if (index > 0) {
      task.depends_on = [{ task_key: drafts[index - 1].taskKey.trim() }];
    }
    return task;
  });

  return { ...job?.settings, name: name.trim(), tasks };
}
