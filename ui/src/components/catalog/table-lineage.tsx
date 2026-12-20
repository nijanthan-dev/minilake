"use client";

import { useQuery } from "@tanstack/react-query";
import { FileText, Table2 } from "lucide-react";
import { useState } from "react";

import { Button } from "@/components/ui/button";
import { Select, SelectContent, SelectItem, SelectTrigger, SelectValue } from "@/components/ui/select";
import { errorMessage } from "@/lib/api/client";
import {
  getColumnLineage,
  getTableLineage,
  type LineageColumn,
  type LineageNode,
  nodeName,
  nodePrograms,
} from "@/lib/api/lineage";

/** What a table comes from, and what uses it. A click on a table opens that table. */
export function TableLineage({
  fullName,
  columns,
  onOpenTable,
}: {
  fullName: string;
  columns: string[];
  onOpenTable: (fullName: string) => void;
}) {
  const [column, setColumn] = useState<string | null>(null);
  const tables = useQuery({ queryKey: ["lineage", fullName], queryFn: () => getTableLineage(fullName), staleTime: 0 });
  const ofColumn = useQuery({
    queryKey: ["lineage", fullName, column],
    queryFn: () => getColumnLineage(fullName, column as string),
    enabled: column !== null,
    staleTime: 0,
  });
  const error = tables.error ?? ofColumn.error;

  return (
    <div className="space-y-6 px-4 py-4">
      {error ? <p className="text-sm text-destructive">{errorMessage(error)}</p> : null}
      <div className="grid gap-6 md:grid-cols-2">
        <Side title="Upstream" nodes={tables.data?.upstreams} empty="MiniLake saw nothing write to this table yet." onOpen={onOpenTable} />
        <Side title="Downstream" nodes={tables.data?.downstreams} empty="Nothing reads this table yet." onOpen={onOpenTable} />
      </div>
      <section className="space-y-3 border-t pt-4">
        <div className="flex items-center gap-2">
          <h3 className="text-sm font-medium">Column</h3>
          <Select value={column} onValueChange={(value) => setColumn(value as string)}>
            <SelectTrigger className="h-8 w-56" aria-label="Column">
              <SelectValue placeholder="Select a column" />
            </SelectTrigger>
            <SelectContent>
              {columns.map((name) => (
                <SelectItem key={name} value={name}>
                  {name}
                </SelectItem>
              ))}
            </SelectContent>
          </Select>
        </div>
        {ofColumn.data ? (
          <div className="grid gap-6 md:grid-cols-2">
            <Columns title="Comes from" columns={ofColumn.data.upstream_cols} />
            <Columns title="Goes to" columns={ofColumn.data.downstream_cols} />
          </div>
        ) : null}
      </section>
    </div>
  );
}

function Side({
  title,
  nodes,
  empty,
  onOpen,
}: {
  title: string;
  nodes?: LineageNode[];
  empty: string;
  onOpen: (fullName: string) => void;
}) {
  return (
    <section className="min-w-0 space-y-2">
      <h3 className="text-sm font-medium">{title}</h3>
      {nodes?.length === 0 ? <p className="text-sm text-muted-foreground">{empty}</p> : null}
      <ul className="space-y-2">
        {(nodes ?? []).map((node, index) => {
          const name = nodeName(node);
          const programs = nodePrograms(node);
          return (
            <li key={name ?? `program-${index}`} className="min-w-0">
              {node.tableInfo && name ? (
                <Button variant="link" size="sm" className="h-auto max-w-full justify-start px-0" onClick={() => onOpen(name)}>
                  <Table2 className="size-3.5 shrink-0" />
                  <span className="truncate">{name}</span>
                </Button>
              ) : name ? (
                <span className="flex items-center gap-1.5 text-sm break-all">
                  <FileText className="size-3.5 shrink-0" />
                  {name}
                </span>
              ) : null}
              {programs.length > 0 ? <p className="text-xs text-muted-foreground break-all">{programs.join(", ")}</p> : null}
            </li>
          );
        })}
      </ul>
    </section>
  );
}

function Columns({ title, columns }: { title: string; columns: LineageColumn[] }) {
  return (
    <section className="min-w-0 space-y-2">
      <h4 className="text-xs text-muted-foreground">{title}</h4>
      {columns.length === 0 ? <p className="text-sm text-muted-foreground">No column.</p> : null}
      <ul className="space-y-1 text-sm">
        {columns.map((c) => {
          const name = [c.catalog_name, c.schema_name, c.table_name, c.name].join(".");
          return (
            <li key={name} className="break-all">
              {name}
            </li>
          );
        })}
      </ul>
    </section>
  );
}
