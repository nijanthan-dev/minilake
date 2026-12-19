"use client";

import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { LayoutDashboard, Loader2, Plus, RefreshCw, Trash2, Upload } from "lucide-react";
import { useState } from "react";
import { toast } from "sonner";

import { WorkspaceShell } from "@/components/layout/workspace-shell";
import { ResultsChart } from "@/components/results/results-chart";
import { ResultsGrid } from "@/components/results/results-grid";
import { Button } from "@/components/ui/button";
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from "@/components/ui/dialog";
import { Input } from "@/components/ui/input";
import { Label } from "@/components/ui/label";
import { Tabs, TabsContent, TabsList, TabsTrigger } from "@/components/ui/tabs";
import { Textarea } from "@/components/ui/textarea";
import { errorMessage } from "@/lib/api/client";
import {
  createDashboard,
  getDashboard,
  listDashboards,
  publishDashboard,
  trashDashboard,
} from "@/lib/api/dashboards";
import { executeStatement } from "@/lib/api/sql";
import { type DashboardDataset, datasetsOf, newDashboard } from "@/lib/dashboard";
import { cn } from "@/lib/utils";
import { useWorkspaceStore } from "@/stores/workspace";

const ROW_LIMIT = 1000;

export default function DashboardsPage() {
  const queryClient = useQueryClient();
  const warehouseId = useWorkspaceStore((s) => s.warehouseId);
  const [selected, setSelected] = useState<string | null>(null);
  const [creating, setCreating] = useState(false);
  const [name, setName] = useState("");
  const [sql, setSql] = useState("SELECT 1 AS value");

  const dashboards = useQuery({ queryKey: ["dashboards"], queryFn: listDashboards });
  const found = dashboards.data ?? [];
  const current = found.some((item) => item.dashboard_id === selected) ? selected : (found[0]?.dashboard_id ?? null);
  const dashboard = useQuery({
    queryKey: ["dashboard", current],
    queryFn: () => getDashboard(current as string),
    enabled: current !== null,
  });
  const datasets = datasetsOf(dashboard.data?.serialized_dashboard);

  const onError = (error: unknown) => toast.error(errorMessage(error));
  async function refresh(message: string) {
    await queryClient.invalidateQueries({ queryKey: ["dashboards"] });
    toast.success(message);
  }

  const create = useMutation({
    mutationFn: () =>
      createDashboard({
        display_name: name.trim(),
        serialized_dashboard: newDashboard(sql),
        warehouse_id: warehouseId ?? undefined,
      }),
    onSuccess: async (made) => {
      setCreating(false);
      setName("");
      await refresh("Dashboard created");
      setSelected(made.dashboard_id);
    },
    onError,
  });
  const publish = useMutation({ mutationFn: publishDashboard, onSuccess: () => refresh("Dashboard published"), onError });
  const trash = useMutation({
    mutationFn: trashDashboard,
    onSuccess: () => refresh("Dashboard moved to the trash"),
    onError,
  });

  return (
    <WorkspaceShell title="Dashboards">
      <div className="flex shrink-0 items-center gap-2 border-b px-3 py-2">
        <Button
          variant="ghost"
          size="sm"
          onClick={() => {
            void queryClient.invalidateQueries({ queryKey: ["dashboards"] });
            void queryClient.invalidateQueries({ queryKey: ["dashboard"] });
            void queryClient.invalidateQueries({ queryKey: ["dataset"] });
          }}
        >
          <RefreshCw className="size-3.5" />
          Refresh
        </Button>
        <Button variant="outline" size="sm" onClick={() => setCreating(true)}>
          <Plus className="size-3.5" />
          New dashboard
        </Button>
        <span className="ml-auto text-xs text-muted-foreground tabular-nums">{found.length} dashboards</span>
      </div>

      <p className="shrink-0 border-b bg-muted/40 px-3 py-2 text-xs text-muted-foreground">
        This page shows the data of each dataset. It does not draw the layout that Databricks draws.
      </p>

      <div className="flex min-h-0 flex-1">
        <nav aria-label="Dashboards" className="w-60 shrink-0 space-y-0.5 overflow-auto border-r p-2">
          {dashboards.isError ? (
            <p className="p-2 text-sm text-destructive">{errorMessage(dashboards.error)}</p>
          ) : null}
          {found.map((item) => (
            <button
              key={item.dashboard_id}
              type="button"
              onClick={() => setSelected(item.dashboard_id)}
              aria-current={item.dashboard_id === current}
              className={cn(
                "flex w-full items-center gap-2 rounded-md px-2 py-1.5 text-left text-sm hover:bg-muted",
                item.dashboard_id === current && "bg-muted font-medium",
              )}
            >
              <LayoutDashboard className="size-4 shrink-0 text-muted-foreground" />
              <span className="truncate">{item.display_name}</span>
            </button>
          ))}
        </nav>

        {current && dashboard.data ? (
          <div className="min-w-0 flex-1 space-y-4 overflow-auto p-4">
            <div className="flex items-center gap-2">
              <div className="min-w-0">
                <h2 className="truncate font-medium">{dashboard.data.display_name}</h2>
                <p className="truncate font-mono text-xs text-muted-foreground">{dashboard.data.path}</p>
              </div>
              <div className="ml-auto flex gap-1">
                <Button variant="outline" size="sm" onClick={() => publish.mutate(current)}>
                  <Upload className="size-3.5" />
                  Publish
                </Button>
                <Button variant="ghost" size="sm" onClick={() => trash.mutate(current)} aria-label="Move to trash">
                  <Trash2 className="size-3.5 text-destructive" />
                </Button>
              </div>
            </div>
            {datasets.length === 0 ? (
              <p className="text-sm text-muted-foreground">This dashboard has no datasets.</p>
            ) : (
              datasets.map((dataset) => (
                <Dataset
                  key={`${current}/${dataset.name}`}
                  dataset={dataset}
                  warehouseId={warehouseId ?? dashboard.data.warehouse_id ?? null}
                />
              ))
            )}
          </div>
        ) : (
          <div className="flex flex-1 flex-col items-center justify-center gap-2 text-sm text-muted-foreground">
            {dashboards.isLoading || dashboard.isLoading ? (
              <Loader2 className="size-5 animate-spin" />
            ) : (
              <>
                <LayoutDashboard className="size-8 opacity-40" />
                {dashboard.isError ? errorMessage(dashboard.error) : "No dashboards yet."}
              </>
            )}
          </div>
        )}
      </div>

      <Dialog open={creating} onOpenChange={setCreating}>
        <DialogContent className="sm:max-w-xl">
          <DialogHeader>
            <DialogTitle>New dashboard</DialogTitle>
            <DialogDescription>
              It starts with one dataset. A bundle or the API can give it more.
            </DialogDescription>
          </DialogHeader>
          <div className="grid gap-4 py-2">
            <div className="grid gap-2">
              <Label htmlFor="dashboard-name">Name</Label>
              <Input id="dashboard-name" value={name} onChange={(event) => setName(event.target.value)} autoFocus />
            </div>
            <div className="grid gap-2">
              <Label htmlFor="dashboard-sql">SQL query</Label>
              <Textarea
                id="dashboard-sql"
                rows={6}
                spellCheck={false}
                className="font-mono text-xs"
                value={sql}
                onChange={(event) => setSql(event.target.value)}
              />
            </div>
          </div>
          <DialogFooter>
            <Button variant="outline" onClick={() => setCreating(false)}>
              Cancel
            </Button>
            <Button onClick={() => create.mutate()} disabled={!name.trim() || !sql.trim() || create.isPending}>
              Create
            </Button>
          </DialogFooter>
        </DialogContent>
      </Dialog>
    </WorkspaceShell>
  );
}

/** The result of the query of one dataset, as a table and as a chart. */
function Dataset({ dataset, warehouseId }: { dataset: DashboardDataset; warehouseId: string | null }) {
  const result = useQuery({
    queryKey: ["dataset", warehouseId, dataset.sql],
    queryFn: ({ signal }) =>
      executeStatement({
        warehouseId: warehouseId as string,
        statement: dataset.sql,
        rowLimit: ROW_LIMIT,
        signal,
      }),
    enabled: Boolean(warehouseId && dataset.sql.trim()),
    retry: false,
  });
  const columns = result.data?.manifest?.schema?.columns ?? [];
  const rows = result.data?.result?.data_array ?? [];

  return (
    <section className="rounded-md border">
      <Tabs defaultValue="table" className="flex-col gap-0">
        <div className="flex items-center gap-2 border-b px-3 py-2">
          <h3 className="truncate text-sm font-medium">{dataset.title}</h3>
          <span className="text-xs text-muted-foreground tabular-nums">
            {result.data ? `${rows.length} rows${result.data.manifest?.truncated ? " (first rows only)" : ""}` : ""}
          </span>
          <TabsList className="ml-auto">
            <TabsTrigger value="table">Table</TabsTrigger>
            <TabsTrigger value="chart">Chart</TabsTrigger>
            <TabsTrigger value="sql">SQL</TabsTrigger>
          </TabsList>
        </div>
        {result.isError ? (
          <p className="p-3 text-sm text-destructive">{errorMessage(result.error)}</p>
        ) : !warehouseId ? (
          <p className="p-3 text-sm text-muted-foreground">Create a warehouse to run the query.</p>
        ) : result.isLoading ? (
          <p className="p-3 text-sm text-muted-foreground">Running…</p>
        ) : null}
        <TabsContent value="table" className="h-72">
          {result.data ? <ResultsGrid columns={columns} rows={rows} /> : null}
        </TabsContent>
        <TabsContent value="chart" className="h-96 overflow-auto">
          {result.data ? <ResultsChart columns={columns} rows={rows} /> : null}
        </TabsContent>
        <TabsContent value="sql">
          <pre className="max-h-72 overflow-auto p-3 font-mono text-xs">{dataset.sql}</pre>
        </TabsContent>
      </Tabs>
    </section>
  );
}
