import { describe, expect, it } from "vitest";

import { chartNumber, parseWholeNumber } from "../numbers";

describe("parseWholeNumber", () => {
  it("accepts only a whole number in the range", () => {
    expect(parseWholeNumber("500", 1, 1000)).toBe(500);
    for (const text of ["", " ", "1.5", "0", "-1", "1001", "abc"]) {
      expect(parseWholeNumber(text, 1, 1000)).toBeNull();
    }
  });
});

describe("chartNumber", () => {
  it("keeps a missing value apart from zero", () => {
    expect(chartNumber(null)).toBeNull();
    expect(chartNumber("")).toBeNull();
    expect(chartNumber("NaN")).toBeNull();
    expect(chartNumber(0)).toBe(0);
  });

  it("reads numbers that arrive as strings", () => {
    expect(chartNumber("12.50")).toBe(12.5);
  });
});
