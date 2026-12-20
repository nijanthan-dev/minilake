import { afterEach, describe, expect, it, vi } from "vitest";

import { executeStatement } from "../api/sql";

const answer = (status: object) => new Response(JSON.stringify({ statement_id: "s1", status }));

describe("executeStatement", () => {
  afterEach(() => {
    vi.unstubAllGlobals();
    vi.useRealTimers();
  });

  function run(...answers: object[]) {
    vi.useFakeTimers();
    const fetch = vi.fn(async () => answer(answers.shift() ?? {}));
    vi.stubGlobal("fetch", fetch);
    const result = executeStatement({ warehouseId: "w", statement: "OPTIMIZE t" });
    result.catch(() => undefined);
    return { fetch, result };
  }

  it("asks again until a long statement ends", async () => {
    const { fetch, result } = run({ state: "RUNNING" }, { state: "RUNNING" }, { state: "SUCCEEDED" });
    await vi.runAllTimersAsync();
    expect((await result).status.state).toBe("SUCCEEDED");
    expect(fetch).toHaveBeenCalledTimes(3);
  });

  it("gives the error of a long statement that fails", async () => {
    const error = { error_code: "INVALID_REQUEST", message: "Delta MERGE failed" };
    const { result } = run({ state: "RUNNING" }, { state: "FAILED", error });
    await vi.runAllTimersAsync();
    await expect(result).rejects.toThrow("Delta MERGE failed");
  });
});
