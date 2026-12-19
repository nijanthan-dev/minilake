import { describe, expect, it } from "vitest";

import { createTreeFilter } from "../catalog-filter";

const paths = [
  ["main"],
  ["main", "sales"],
  ["main", "sales", "orders"],
  ["main", "sales", "orders", "customer_id"],
  ["main", "sales", "items"],
  ["main", "hr"],
  ["dev"],
];

describe("createTreeFilter", () => {
  it("shows and opens the way to a column", () => {
    const filter = createTreeFilter("customer", paths);
    const shown = paths.filter(filter.isVisible).map((path) => path.join("."));
    expect(shown).toEqual(["main", "main.sales", "main.sales.orders", "main.sales.orders.customer_id"]);
    expect(filter.isOpen(["main", "sales", "orders"])).toBe(true);
  });

  it("shows everything below a match, but does not open it", () => {
    const filter = createTreeFilter("sales", paths);
    expect(filter.isVisible(["main", "sales", "items"])).toBe(true);
    expect(filter.isVisible(["main", "hr"])).toBe(false);
    expect(filter.isOpen(["main"])).toBe(true);
    expect(filter.isOpen(["main", "sales"])).toBe(false);
  });
});
