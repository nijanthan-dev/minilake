import type { CellValue } from "./api/types";

/** Read a whole number in a range from a text field, or null while the text is not one. */
export function parseWholeNumber(text: string, min: number, max: number): number | null {
  const value = Number(text);
  return text.trim() !== "" && Number.isInteger(value) && value >= min && value <= max ? value : null;
}

/** The value to plot. A NULL stays null, because a chart must not show it as zero. */
export function chartNumber(value: CellValue | undefined): number | null {
  if (value === null || value === undefined || value === "") return null;
  const number = Number(value);
  return Number.isFinite(number) ? number : null;
}
