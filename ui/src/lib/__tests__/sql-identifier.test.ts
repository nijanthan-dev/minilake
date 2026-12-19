import { describe, expect, it } from "vitest";

import {
  dottedPrefix,
  hasOwnLimit,
  isRepeatableQuery,
  previewStatement,
  qualifiedName,
  quoteIdentifier,
  tableRef,
} from "../sql-identifier";

describe("quoteIdentifier", () => {
  it("leaves plain identifiers bare", () => {
    expect(quoteIdentifier("orders")).toBe("orders");
    expect(quoteIdentifier("order_items_2024")).toBe("order_items_2024");
  });

  it("quotes identifiers that need it", () => {
    expect(quoteIdentifier("my table")).toBe('"my table"');
    expect(quoteIdentifier("2024_orders")).toBe('"2024_orders"');
    expect(quoteIdentifier("order-items")).toBe('"order-items"');
  });

  it("quotes reserved words", () => {
    expect(quoteIdentifier("select")).toBe('"select"');
    expect(quoteIdentifier("TABLE")).toBe('"TABLE"');
  });

  it("escapes embedded double quotes by doubling them", () => {
    expect(quoteIdentifier('we"ird')).toBe('"we""ird"');
  });
});

describe("qualifiedName", () => {
  it("joins parts and skips empty ones", () => {
    expect(qualifiedName("main", "sales", "orders")).toBe("main.sales.orders");
    expect(qualifiedName("main", null, "orders")).toBe("main.orders");
  });

  it("quotes each part independently", () => {
    expect(tableRef("main", "my schema", "orders")).toBe('main."my schema".orders');
  });
});

describe("dottedPrefix", () => {
  it("reads the names before the dot", () => {
    expect(dottedPrefix("SELECT * FROM main.sales.")).toEqual(["main", "sales"]);
    expect(dottedPrefix('FROM "my-cat"."a ""b""".')).toEqual(["my-cat", 'a "b"']);
  });

  it("is null when no dot ends the text", () => {
    expect(dottedPrefix("SELECT main")).toBeNull();
    expect(dottedPrefix("")).toBeNull();
  });
});

describe("previewStatement", () => {
  it("builds a bounded SELECT", () => {
    expect(previewStatement("main", "sales", "orders", 10)).toBe("SELECT * FROM main.sales.orders LIMIT 10;");
  });
});

describe("hasOwnLimit", () => {
  it("finds a LIMIT at the end", () => {
    expect(hasOwnLimit("SELECT * FROM orders LIMIT 5")).toBe(true);
    expect(hasOwnLimit("select * from orders limit 5 ;\n")).toBe(true);
  });

  it("finds a LIMIT before an OFFSET or a comment", () => {
    expect(hasOwnLimit("SELECT * FROM orders LIMIT 3000 OFFSET 10")).toBe(true);
    expect(hasOwnLimit("SELECT * FROM orders LIMIT 3000 -- note")).toBe(true);
    expect(hasOwnLimit("SELECT * FROM orders LIMIT 3000; /* it's\nall */")).toBe(true);
  });

  it("ignores a LIMIT inside a comment or a string", () => {
    expect(hasOwnLimit("SELECT 1 -- limit 5")).toBe(false);
    expect(hasOwnLimit("SELECT '--', 1 /* limit 5 */")).toBe(false);
    expect(hasOwnLimit("SELECT 'limit 5'")).toBe(false);
  });

  it("ignores a LIMIT that does not cap the whole result", () => {
    expect(hasOwnLimit("SELECT * FROM orders")).toBe(false);
    expect(hasOwnLimit("SELECT * FROM (SELECT * FROM orders LIMIT 5) JOIN items USING (id)")).toBe(false);
  });
});

describe("isRepeatableQuery", () => {
  it("accepts a single query", () => {
    for (const sql of [
      "SELECT * FROM orders;",
      "WITH x AS (SELECT 1) SELECT * FROM x",
      "-- all orders\n/* main */ select 1",
      "SHOW TABLES",
    ]) {
      expect(isRepeatableQuery(sql)).toBe(true);
    }
  });

  it("refuses everything that can change data", () => {
    for (const sql of [
      "INSERT INTO orders VALUES (1) RETURNING id",
      "WITH x AS (SELECT 1) INSERT INTO orders SELECT * FROM x RETURNING id",
      "-- select\nDELETE FROM orders RETURNING *",
      "SELECT 1; DROP TABLE orders",
      "SELECT nextval('order_ids')",
      "CREATE TABLE t AS SELECT 1",
    ]) {
      expect(isRepeatableQuery(sql)).toBe(false);
    }
  });
});
