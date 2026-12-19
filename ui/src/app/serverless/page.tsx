"use client";

import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { Check, Copy, Download, Loader2, Plus, RefreshCw, Trash2 } from "lucide-react";
import { useState } from "react";
import { toast } from "sonner";

import { WorkspaceShell } from "@/components/layout/workspace-shell";
import { Badge } from "@/components/ui/badge";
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
import { Select, SelectContent, SelectItem, SelectTrigger, SelectValue } from "@/components/ui/select";
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from "@/components/ui/table";
import { errorMessage } from "@/lib/api/client";
import {
  createInstance,
  deleteInstance,
  listEnvironments,
  listInstances,
  setUpEnvironment,
} from "@/lib/api/serverless";
import type { ServerlessInstance } from "@/lib/api/types";

function stateVariant(state: ServerlessInstance["state"]) {
  if (state === "RUNNING") return "secondary" as const;
  if (state === "FAILED") return "destructive" as const;
  return "outline" as const;
}

export default function ServerlessPage() {
  const queryClient = useQueryClient();
  const [creating, setCreating] = useState(false);
  const [version, setVersion] = useState("");
  const [name, setName] = useState("");
  const [dependencies, setDependencies] = useState("");

  const query = useQuery({
    queryKey: ["serverless"],
    queryFn: listInstances,
    // An instance becomes RUNNING by itself, so poll while one starts.
    refetchInterval: (current) =>
      (current.state.data?.instances ?? []).some((instance) => instance.state === "PENDING") ? 1000 : false,
  });
  const environments = useQuery({
    queryKey: ["serverless-environments"],
    queryFn: listEnvironments,
    refetchInterval: (current) =>
      (current.state.data?.environments ?? []).some((item) => item.state === "SETTING_UP") ? 2000 : false,
  });
  const instances = query.data?.instances ?? [];
  const versions = query.data?.environment_versions ?? [];
  const selected = version || versions[versions.length - 1] || "";

  const onError = (error: unknown) => toast.error(errorMessage(error));

  const create = useMutation({
    mutationFn: () =>
      createInstance({
        environment_version: selected,
        name: name.trim() || undefined,
        dependencies: dependencies.split(/[\s,]+/).filter(Boolean),
      }),
    onSuccess: async () => {
      setCreating(false);
      setName("");
      setDependencies("");
      await queryClient.invalidateQueries({ queryKey: ["serverless"] });
      await queryClient.invalidateQueries({ queryKey: ["serverless-environments"] });
    },
    onError,
  });

  const setUp = useMutation({
    mutationFn: setUpEnvironment,
    onSuccess: () => queryClient.invalidateQueries({ queryKey: ["serverless-environments"] }),
    onError,
  });

  const remove = useMutation({
    mutationFn: deleteInstance,
    onSuccess: async () => {
      await queryClient.invalidateQueries({ queryKey: ["serverless"] });
      toast.success("Instance deleted");
    },
    onError,
  });

  async function copy(text: string) {
    try {
      await navigator.clipboard.writeText(text);
      toast.success("Copied");
    } catch (error) {
      onError(error);
    }
  }

  return (
    <WorkspaceShell title="Serverless">
      <div className="flex shrink-0 items-center gap-2 border-b px-3 py-2">
        <Button variant="ghost" size="sm" onClick={() => {
            query.refetch();
            environments.refetch();
          }}>
          <RefreshCw className="size-3.5" />
          Refresh
        </Button>
        <Button variant="outline" size="sm" onClick={() => setCreating(true)} disabled={!query.data}>
          <Plus className="size-3.5" />
          New instance
        </Button>
        <span className="ml-auto text-xs text-muted-foreground tabular-nums">{instances.length} instances</span>
      </div>

      <p className="shrink-0 border-b bg-muted/40 px-3 py-2 text-xs text-muted-foreground">
        An instance is a real Spark engine on this machine, with the Python libraries of one Databricks
        serverless environment. Jobs do not need one: each serverless task starts its own engine.
      </p>

      <section className="shrink-0 border-b px-3 py-3" aria-labelledby="serverless-setup">
        <h2 id="serverless-setup" className="text-sm font-medium">
          Environments
        </h2>
        <p className="mt-1 text-xs text-muted-foreground">
          Serverless is optional. Set up only the versions that you use. Each one is a download of about 0.5 GB.
        </p>
        {environments.isError ? (
          <p className="mt-2 text-xs text-destructive">{errorMessage(environments.error)}</p>
        ) : null}
        <ul className="mt-2 grid gap-2 sm:grid-cols-3">
          {(environments.data?.environments ?? []).map((item) => (
            <li key={item.environment_version} className="rounded-md border p-3">
              <div className="flex min-h-8 items-center justify-between gap-2">
                <span className="text-sm">Version {item.environment_version}</span>
                {item.state === "READY" ? (
                  <Badge variant="secondary">
                    <Check className="size-3" />
                    Ready
                  </Badge>
                ) : item.state === "UNAVAILABLE" ? (
                  <Badge variant="outline">Not available</Badge>
                ) : (
                  <Button
                    variant="outline"
                    size="sm"
                    onClick={() => setUp.mutate(item.environment_version)}
                    disabled={item.state === "SETTING_UP" || setUp.isPending}
                    aria-label={`Set up version ${item.environment_version}`}
                  >
                    {item.state === "SETTING_UP" ? (
                      <Loader2 className="size-3.5 animate-spin" />
                    ) : (
                      <Download className="size-3.5" />
                    )}
                    {item.state === "SETTING_UP" ? "Setting up" : item.state === "FAILED" ? "Try again" : "Set up"}
                  </Button>
                )}
              </div>
              {item.state_message ? (
                <p
                  className={`mt-1 text-xs break-words ${item.state === "FAILED" ? "text-destructive" : "text-muted-foreground"}`}
                >
                  {item.state_message}
                </p>
              ) : null}
            </li>
          ))}
        </ul>
      </section>

      <div className="min-h-0 flex-1 overflow-auto">
        {query.isLoading ? (
          <div className="flex h-full items-center justify-center text-sm text-muted-foreground">
            <Loader2 className="mr-2 size-4 animate-spin" />
            Loading…
          </div>
        ) : query.isError ? (
          <div className="p-4 text-sm text-destructive">{errorMessage(query.error)}</div>
        ) : (
          <Table>
            <TableHeader className="sticky top-0 bg-background">
              <TableRow>
                <TableHead>Name</TableHead>
                <TableHead className="w-[110px]">Environment</TableHead>
                <TableHead className="w-[110px]">State</TableHead>
                <TableHead>Connect</TableHead>
                <TableHead className="w-[60px]" />
              </TableRow>
            </TableHeader>
            <TableBody>
              {instances.length === 0 ? (
                <TableRow>
                  <TableCell colSpan={5} className="py-10 text-center text-muted-foreground">
                    No instances yet.
                  </TableCell>
                </TableRow>
              ) : (
                instances.map((instance) => (
                  <TableRow key={instance.name}>
                    <TableCell>{instance.name}</TableCell>
                    <TableCell className="tabular-nums">{instance.environment_version}</TableCell>
                    <TableCell>
                      <Badge variant={stateVariant(instance.state)}>{instance.state}</Badge>
                    </TableCell>
                    <TableCell className="whitespace-normal text-xs">
                      {instance.state === "RUNNING" ? (
                        <div className="flex flex-col items-start gap-1">
                          {[instance.url, `docker exec -it ${instance.container_name} python`].map((text) => (
                            <button
                              key={text}
                              type="button"
                              className="inline-flex items-center gap-1.5 font-mono hover:underline"
                              onClick={() => copy(text)}
                              aria-label={`Copy ${text}`}
                            >
                              {text}
                              <Copy className="size-3 text-muted-foreground" />
                            </button>
                          ))}
                        </div>
                      ) : null}
                      {instance.state_message ? (
                        <span className={instance.state === "FAILED" ? "text-destructive" : "text-muted-foreground"}>
                          {instance.state_message}
                        </span>
                      ) : null}
                    </TableCell>
                    <TableCell>
                      <Button
                        variant="ghost"
                        size="sm"
                        onClick={() => remove.mutate(instance.name)}
                        disabled={remove.isPending}
                        aria-label={`Delete ${instance.name}`}
                      >
                        <Trash2 className="size-3.5 text-destructive" />
                      </Button>
                    </TableCell>
                  </TableRow>
                ))
              )}
            </TableBody>
          </Table>
        )}
      </div>

      <Dialog open={creating} onOpenChange={setCreating}>
        <DialogContent>
          <DialogHeader>
            <DialogTitle>New serverless instance</DialogTitle>
            <DialogDescription>
              If the version is not set up yet, MiniLake does that first, which takes some minutes.
            </DialogDescription>
          </DialogHeader>
          <div className="grid gap-4 py-2">
            <div className="grid gap-2">
              <Label htmlFor="serverless-version">Environment version</Label>
              <Select
                value={selected}
                onValueChange={(value) => setVersion(String(value))}
                items={versions.map((value) => ({ value, label: `Version ${value}` }))}
              >
                <SelectTrigger className="w-full" id="serverless-version">
                  <SelectValue />
                </SelectTrigger>
                <SelectContent>
                  {versions.map((value) => (
                    <SelectItem key={value} value={value}>
                      Version {value}
                    </SelectItem>
                  ))}
                </SelectContent>
              </Select>
            </div>
            <div className="grid gap-2">
              <Label htmlFor="serverless-name">Name (optional)</Label>
              <Input
                id="serverless-name"
                value={name}
                onChange={(event) => setName(event.target.value)}
                placeholder={`serverless-${selected}`}
              />
            </div>
            <div className="grid gap-2">
              <Label htmlFor="serverless-dependencies">More libraries (optional)</Label>
              <Input
                id="serverless-dependencies"
                value={dependencies}
                onChange={(event) => setDependencies(event.target.value)}
                placeholder="six==1.17.0, /Workspace/Shared/my.whl"
              />
            </div>
          </div>
          <DialogFooter>
            <Button variant="outline" onClick={() => setCreating(false)}>
              Cancel
            </Button>
            <Button onClick={() => create.mutate()} disabled={!selected || create.isPending}>
              Create
            </Button>
          </DialogFooter>
        </DialogContent>
      </Dialog>
    </WorkspaceShell>
  );
}
