"use client";

import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { Loader2, RefreshCw, Trash2 } from "lucide-react";
import { toast } from "sonner";

import { Badge } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from "@/components/ui/table";
import { errorMessage } from "@/lib/api/client";
import {
  createMonitor,
  deleteMonitor,
  getMonitor,
  listMonitorRefreshes,
  type MonitorRefresh,
  refreshMonitor,
  type TableMonitor,
} from "@/lib/api/monitors";

const isActive = (refresh: MonitorRefresh) => refresh.state === "PENDING" || refresh.state === "RUNNING";

function kindOf(monitor: TableMonitor): string {
  if (monitor.time_series) {
    return `Windows of ${monitor.time_series.granularities.join(", ")} on ${monitor.time_series.timestamp_col}`;
  }
  return monitor.inference_log ? "Predictions of a model" : "The whole table";
}

/** The monitor of a table: start one, compute its metrics again, and open the tables with metrics. */
export function TableQuality({
  fullName,
  schemaName,
  onPreview,
}: {
  fullName: string;
  schemaName: string;
  onPreview: (fullName: string) => void;
}) {
  const queryClient = useQueryClient();
  const monitor = useQuery({ queryKey: ["monitor", fullName], queryFn: () => getMonitor(fullName) });
  const refreshes = useQuery({
    queryKey: ["monitor-refreshes", fullName],
    queryFn: () => listMonitorRefreshes(fullName),
    enabled: Boolean(monitor.data),
    refetchInterval: (current) => (current.state.data?.some(isActive) ? 1000 : false),
  });

  const onError = (error: unknown) => toast.error(errorMessage(error));
  const onSuccess = async () => {
    await queryClient.invalidateQueries({ queryKey: ["monitor", fullName] });
    await queryClient.invalidateQueries({ queryKey: ["monitor-refreshes", fullName] });
  };
  const create = useMutation({ mutationFn: () => createMonitor(fullName, schemaName), onSuccess, onError });
  const refresh = useMutation({ mutationFn: () => refreshMonitor(fullName), onSuccess, onError });
  const remove = useMutation({ mutationFn: () => deleteMonitor(fullName), onSuccess, onError });

  if (monitor.error) return <p className="px-4 py-4 text-sm text-destructive">{errorMessage(monitor.error)}</p>;
  if (monitor.data === undefined) return null;
  if (monitor.data === null) {
    return (
      <div className="space-y-3 px-4 py-4">
        <p className="max-w-prose text-sm text-muted-foreground">
          A monitor computes the nulls, the distinct values and the quantiles of each column, and what changed since the
          last refresh. It writes them to two tables in {schemaName}.
        </p>
        <Button size="sm" onClick={() => create.mutate()} disabled={create.isPending}>
          {create.isPending ? <Loader2 className="size-3.5 animate-spin" /> : null}
          Monitor this table
        </Button>
      </div>
    );
  }

  const { profile_metrics_table_name: profile, drift_metrics_table_name: drift } = monitor.data;
  const busy = refresh.isPending || (refreshes.data ?? []).some(isActive);
  return (
    <div className="space-y-4 px-4 py-4">
      <div className="flex flex-wrap items-center gap-2">
        <span className="text-sm">{kindOf(monitor.data)}</span>
        <div className="ml-auto flex flex-wrap gap-1">
          <Button variant="outline" size="sm" onClick={() => onPreview(profile)}>
            Profile metrics
          </Button>
          <Button variant="outline" size="sm" onClick={() => onPreview(drift)}>
            Drift metrics
          </Button>
          <Button variant="outline" size="sm" onClick={() => refresh.mutate()} disabled={busy}>
            {busy ? <Loader2 className="size-3.5 animate-spin" /> : <RefreshCw className="size-3.5" />}
            Refresh metrics
          </Button>
          <Button variant="ghost" size="sm" onClick={() => remove.mutate()} disabled={remove.isPending} aria-label="Delete monitor">
            <Trash2 className="size-3.5 text-destructive" />
          </Button>
        </div>
      </div>
      <Table>
        <TableHeader>
          <TableRow>
            <TableHead>Started</TableHead>
            <TableHead>State</TableHead>
            <TableHead>Trigger</TableHead>
            <TableHead>Message</TableHead>
          </TableRow>
        </TableHeader>
        <TableBody>
          {(refreshes.data ?? []).map((entry) => (
            <TableRow key={entry.refresh_id}>
              <TableCell className="text-xs tabular-nums">{new Date(entry.start_time_ms).toLocaleString()}</TableCell>
              <TableCell>
                <Badge variant={entry.state === "FAILED" ? "destructive" : "secondary"}>{entry.state}</Badge>
              </TableCell>
              <TableCell className="text-xs">{entry.trigger ?? "-"}</TableCell>
              <TableCell className="text-xs break-all text-muted-foreground">{entry.message || "-"}</TableCell>
            </TableRow>
          ))}
        </TableBody>
      </Table>
    </div>
  );
}
