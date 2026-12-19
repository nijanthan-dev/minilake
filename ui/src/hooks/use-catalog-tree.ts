"use client";

import { useQueries, useQuery } from "@tanstack/react-query";

import { getTable, listCatalogs, listSchemas, listTables, listVolumes } from "@/lib/api/catalog";
import type { Catalog } from "@/lib/api/types";
import { createTreeFilter } from "@/lib/catalog-filter";

/**
 * Shared query keys for Unity Catalog reads.
 *
 * Centralised so the explorer, the catalog page and the autocomplete provider
 * hit one cache instead of three, and so a "Refresh" anywhere invalidates all
 * of them.
 */
export const catalogKeys = {
  catalogs: ["uc", "catalogs"] as const,
  schemas: (catalog: string) => ["uc", "schemas", catalog] as const,
  tables: (catalog: string, schema: string) => ["uc", "tables", catalog, schema] as const,
  volumes: (catalog: string, schema: string) => ["uc", "volumes", catalog, schema] as const,
  table: (fullName: string) => ["uc", "table", fullName] as const,
};

export function useCatalogs() {
  return useQuery({ queryKey: catalogKeys.catalogs, queryFn: listCatalogs });
}

export function useSchemas(catalog: string | null, enabled = true) {
  return useQuery({
    queryKey: catalogKeys.schemas(catalog ?? ""),
    queryFn: () => listSchemas(catalog as string),
    enabled: Boolean(catalog) && enabled,
  });
}

export function useTables(catalog: string | null, schema: string | null, enabled = true) {
  return useQuery({
    queryKey: catalogKeys.tables(catalog ?? "", schema ?? ""),
    queryFn: () => listTables(catalog as string, schema as string),
    enabled: Boolean(catalog && schema) && enabled,
  });
}

export function useVolumes(catalog: string | null, schema: string | null, enabled = true) {
  return useQuery({
    queryKey: catalogKeys.volumes(catalog ?? "", schema ?? ""),
    queryFn: () => listVolumes(catalog as string, schema as string),
    enabled: Boolean(catalog && schema) && enabled,
  });
}

/** One table with its columns: the only endpoint that returns column metadata. */
export function useTableDetails(fullName: string | null) {
  return useQuery({
    queryKey: catalogKeys.table(fullName ?? ""),
    queryFn: () => getTable(fullName as string),
    enabled: Boolean(fullName),
  });
}

/**
 * Search the whole tree, also the parts the user never opened.
 *
 * Loads every schema, table and volume list, but only while there is a search text. The
 * nodes read the same cache keys, so they need no second request.
 */
export function useTreeFilter(needle: string, catalogs: Catalog[]) {
  const schemaLists = useQueries({
    queries: (needle ? catalogs : []).map((catalog) => ({
      queryKey: catalogKeys.schemas(catalog.name),
      queryFn: () => listSchemas(catalog.name),
    })),
  });
  const schemas = schemaLists.flatMap((list) => list.data ?? []);
  const tableLists = useQueries({
    queries: schemas.map((schema) => ({
      queryKey: catalogKeys.tables(schema.catalog_name, schema.name),
      queryFn: () => listTables(schema.catalog_name, schema.name),
    })),
  });
  const volumeLists = useQueries({
    queries: schemas.map((schema) => ({
      queryKey: catalogKeys.volumes(schema.catalog_name, schema.name),
      queryFn: () => listVolumes(schema.catalog_name, schema.name),
    })),
  });
  if (!needle) return { filter: null, isSearching: false };

  const paths = [
    ...catalogs.map((catalog) => [catalog.name]),
    ...schemas.map((schema) => [schema.catalog_name, schema.name]),
    ...tableLists.flatMap((list) =>
      (list.data ?? []).flatMap((table) => {
        const path = [table.catalog_name, table.schema_name, table.name];
        return [path, ...(table.columns ?? []).map((column) => [...path, column.name])];
      }),
    ),
    ...volumeLists.flatMap((list) =>
      (list.data ?? []).map((volume) => [volume.catalog_name, volume.schema_name, volume.name]),
    ),
  ];
  return {
    filter: createTreeFilter(needle, paths),
    isSearching: [...schemaLists, ...tableLists, ...volumeLists].some((list) => list.isLoading),
  };
}
