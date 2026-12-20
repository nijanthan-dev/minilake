import { describe, expect, it } from "vitest";

import { triggerText } from "../job-triggers";

describe("triggerText", () => {
  const schedule = { job_id: 1, type: "schedule", pause_status: "UNPAUSED", next_time: 1_800_000_000_000 } as const;

  it("shows the next start", () => {
    expect(triggerText(schedule, true)).toBe(`Schedule: next ${new Date(schedule.next_time).toLocaleString()}`);
    expect(triggerText({ job_id: 1, type: "file_arrival" }, true)).toBe("New files");
  });

  it("says why a trigger does not start the job", () => {
    expect(triggerText({ ...schedule, pause_status: "PAUSED" }, true)).toBe("Schedule: paused");
    expect(triggerText(schedule, false)).toContain("MINILAKE_JOB_TRIGGERS=0");
    expect(triggerText({ ...schedule, error: "no such table" }, true)).toBe("Schedule: no such table");
    expect(triggerText({ job_id: 1, error: "wrong" }, true)).toBe("Trigger: wrong");
  });
});
