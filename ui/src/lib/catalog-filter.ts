/** A catalog, schema, table, volume or column as its path from the top of the tree. */
export type TreePath = string[];

export interface TreeFilter {
  /** The node matches, is below a match, or leads to one. */
  isVisible: (path: TreePath) => boolean;
  /** The node leads to a match, so the tree shows its children. */
  isOpen: (path: TreePath) => boolean;
}

const keyOf = (path: TreePath) => JSON.stringify(path);

/** Decide what the catalog tree shows for a search text (lower case, not empty). */
export function createTreeFilter(needle: string, paths: TreePath[]): TreeFilter {
  const matches = (name: string) => name.toLowerCase().includes(needle);
  const open = new Set<string>();
  for (const path of paths) {
    if (!matches(path[path.length - 1])) continue;
    for (let length = 1; length < path.length; length += 1) open.add(keyOf(path.slice(0, length)));
  }
  const isOpen = (path: TreePath) => open.has(keyOf(path));
  return { isOpen, isVisible: (path) => path.some(matches) || isOpen(path) };
}
