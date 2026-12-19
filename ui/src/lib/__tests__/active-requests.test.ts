import { describe, expect, it } from "vitest";

import { abortRequest, startRequest } from "../active-requests";

describe("startRequest", () => {
  it("aborts the previous request, which then no longer counts", () => {
    const first = startRequest("tab");
    const second = startRequest("tab");
    expect(first.signal.aborted).toBe(true);
    expect(first.isCurrent()).toBe(false);

    // The late end of the first request must not remove the second one.
    first.finish();
    expect(second.isCurrent()).toBe(true);
    abortRequest("tab");
    expect(second.signal.aborted).toBe(true);
    expect(second.isCurrent()).toBe(true);
  });

  it("keeps tabs apart and forgets a finished request", () => {
    const one = startRequest("one");
    const two = startRequest("two");
    one.finish();
    abortRequest("one");
    expect(one.signal.aborted).toBe(false);
    expect(two.isCurrent()).toBe(true);
  });
});
