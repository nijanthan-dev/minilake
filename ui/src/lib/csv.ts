import type { CellValue } from "./api/types";

const FORMULA_START = /^[=+\-@\t\r]/;
const PLAIN_NUMBER = /^[+-]?(?:(?:\d+\.?\d*|\.\d+)(?:e[+-]?\d+)?|inf(?:inity)?)$/i;

/**
 * Quote a CSV field per RFC 4180, doubling embedded quotes.
 *
 * A spreadsheet runs a text such as `=HYPERLINK(...)` as a formula. The apostrophe in front
 * makes it plain text. Numbers stay as they are, also a DECIMAL, which arrives as a string.
 */
export function csvField(value: CellValue): string {
  if (value === null || value === undefined) return "";
  let text = String(value);
  if (FORMULA_START.test(text) && !PLAIN_NUMBER.test(text)) text = `'${text}`;
  return /[",\n\r]/.test(text) ? `"${text.replace(/"/g, '""')}"` : text;
}

/** Render a result set as CSV, header row included. */
export function toCsv(columns: string[], rows: CellValue[][]): string {
  const lines = [columns.map(csvField).join(",")];
  for (const row of rows) lines.push(row.map(csvField).join(","));
  return lines.join("\n");
}

/** Give repeated column names a number (`id`, `id_1`), because an object holds each key once. */
function uniqueKeys(columns: string[]): string[] {
  const taken = new Set(columns);
  const used = new Set<string>();
  return columns.map((name) => {
    let key = name;
    for (let i = 1; used.has(key) || (key !== name && taken.has(key)); i += 1) key = `${name}_${i}`;
    used.add(key);
    return key;
  });
}

/** Render a result set as an array of JSON objects, keyed by column name. */
export function toJson(columns: string[], rows: CellValue[][]): string {
  const keys = uniqueKeys(columns);
  const objects = rows.map((row) => Object.fromEntries(keys.map((key, i) => [key, row[i] ?? null])));
  return JSON.stringify(objects, null, 2);
}

/**
 * Hand the user a file.
 *
 * Only ever called from a click handler on a same-origin blob: this is the
 * page saving data it already has, not fetching anything new.
 */
export function downloadBlob(filename: string, content: BlobPart, mimeType: string): void {
  const url = URL.createObjectURL(new Blob([content], { type: mimeType }));
  const anchor = document.createElement("a");
  anchor.href = url;
  anchor.download = filename;
  document.body.appendChild(anchor);
  anchor.click();
  anchor.remove();
  URL.revokeObjectURL(url);
}
