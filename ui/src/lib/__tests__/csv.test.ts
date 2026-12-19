import { describe, expect, it } from "vitest";

import { csvField, toCsv, toJson } from "../csv";

describe("csvField", () => {
  it("renders null and undefined as an empty field", () => {
    expect(csvField(null)).toBe("");
  });

  it("leaves plain values unquoted", () => {
    expect(csvField("alice")).toBe("alice");
    expect(csvField(42)).toBe("42");
    expect(csvField(true)).toBe("true");
  });

  it("quotes fields containing a comma, quote or newline", () => {
    expect(csvField("a,b")).toBe('"a,b"');
    expect(csvField('say "hi"')).toBe('"say ""hi"""');
    expect(csvField("line1\nline2")).toBe('"line1\nline2"');
  });

  it("turns a formula into plain text", () => {
    expect(csvField('=HYPERLINK("x")')).toBe(`"'=HYPERLINK(""x"")"`);
    for (const text of ["@SUM(A1)", "+1+1", "-1 day", "\tx", "-"]) expect(csvField(text)).toBe(`'${text}`);
    expect(csvField("\r=1")).toBe(`"'\r=1"`);
  });

  it("leaves numbers alone, also when they arrive as strings", () => {
    for (const text of ["-5", "+1", "1e5", "-1.50", "-.5", "-2E-3", "-Infinity"]) expect(csvField(text)).toBe(text);
    expect(csvField(-5)).toBe("-5");
  });
});

describe("toCsv", () => {
  it("emits a header row followed by the data", () => {
    expect(toCsv(["id", "name"], [[1, "alice"], [2, "bob"]])).toBe("id,name\n1,alice\n2,bob");
  });

  it("turns a formula in a column name into plain text", () => {
    expect(toCsv(["=1+1", "id"], [])).toBe("'=1+1,id");
  });

  it("emits just the header for an empty result", () => {
    expect(toCsv(["id"], [])).toBe("id");
  });
});

describe("toJson", () => {
  it("keeps every column when names repeat", () => {
    expect(JSON.parse(toJson(["id", "id", "id_1"], [[1, 2, 3]]))).toEqual([{ id: 1, id_2: 2, id_1: 3 }]);
  });

  it("keys each row by column name", () => {
    expect(JSON.parse(toJson(["id", "name"], [[1, "alice"]]))).toEqual([{ id: 1, name: "alice" }]);
  });

  it("preserves nulls rather than dropping the key", () => {
    expect(JSON.parse(toJson(["id", "name"], [[1, null]]))).toEqual([{ id: 1, name: null }]);
  });
});
