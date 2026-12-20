import type { JobTrigger } from "./api/types";

const NAMES: Record<string, string> = {
  schedule: "Schedule",
  periodic: "Interval",
  file_arrival: "New files",
  table_update: "Table update",
  job_completion: "End of a job",
  continuous: "Continuous",
};

/** One line about a trigger. `isRunning` is false when MINILAKE_JOB_TRIGGERS=0 turns all of them off. */
export function triggerText(trigger: JobTrigger, isRunning: boolean): string {
  const name = NAMES[trigger.type ?? ""] ?? trigger.type ?? "Trigger";
  if (trigger.error) return `${name}: ${trigger.error}`;
  if (trigger.pause_status === "PAUSED") return `${name}: paused`;
  if (!isRunning) return `${name}: off (MINILAKE_JOB_TRIGGERS=0)`;
  if (trigger.next_time) return `${name}: next ${new Date(trigger.next_time).toLocaleString()}`;
  return name;
}
