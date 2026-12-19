import type { Library } from "./api/types";

/** Text of the user as a library: a path to a wheel, a JAR or a requirements file, or a PyPI package. */
export function parseLibrary(text: string): Library {
  const value = text.trim();
  if (value.endsWith(".whl")) return { whl: value };
  if (value.endsWith(".jar")) return { jar: value };
  if (value.endsWith("requirements.txt")) return { requirements: value };
  return { pypi: { package: value } };
}

export function libraryName(library: Library): string {
  const [kind, value] = Object.entries(library)[0] ?? ["", ""];
  if (typeof value === "string") return value;
  const { package: name, coordinates } = (value ?? {}) as { package?: string; coordinates?: string };
  return name ?? coordinates ?? kind;
}
