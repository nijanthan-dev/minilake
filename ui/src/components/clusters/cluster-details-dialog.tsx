"use client";

import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { Loader2, Play, Plus, Trash2 } from "lucide-react";
import { useEffect, useRef, useState } from "react";
import { toast } from "sonner";

import { Badge } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";
import { Dialog, DialogContent, DialogDescription, DialogHeader, DialogTitle } from "@/components/ui/dialog";
import { Input } from "@/components/ui/input";
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from "@/components/ui/table";
import { Tabs, TabsContent, TabsList, TabsTrigger } from "@/components/ui/tabs";
import { Textarea } from "@/components/ui/textarea";
import { errorMessage } from "@/lib/api/client";
import {
  type CommandLanguage,
  changeLibrary,
  createContext,
  destroyContext,
  listClusterEvents,
  listLibraries,
  runCommand,
} from "@/lib/api/clusters";
import type { Cluster, CommandResults, Library } from "@/lib/api/types";
import { libraryName, parseLibrary } from "@/lib/libraries";

export function ClusterDetailsDialog({ cluster, onClose }: { cluster: Cluster; onClose: () => void }) {
  return (
    <Dialog open onOpenChange={(open) => !open && onClose()}>
      <DialogContent className="sm:max-w-3xl">
        <DialogHeader>
          <DialogTitle>{cluster.cluster_name ?? cluster.cluster_id}</DialogTitle>
          <DialogDescription>
            {cluster.cluster_id} <Badge variant="outline">{cluster.state}</Badge>
          </DialogDescription>
        </DialogHeader>
        <Tabs defaultValue="command" className="flex-col">
          <TabsList>
            <TabsTrigger value="command">Run a command</TabsTrigger>
            <TabsTrigger value="libraries">Libraries</TabsTrigger>
            <TabsTrigger value="events">Events</TabsTrigger>
            <TabsTrigger value="json">All fields</TabsTrigger>
          </TabsList>
          <TabsContent value="command">
            <Commands cluster={cluster} />
          </TabsContent>
          <TabsContent value="libraries">
            <Libraries cluster={cluster} />
          </TabsContent>
          <TabsContent value="events">
            <Events cluster={cluster} />
          </TabsContent>
          <TabsContent value="json">
            <pre className="max-h-[50vh] overflow-auto rounded-md border bg-muted/40 p-3 font-mono text-xs">
              {JSON.stringify(cluster, null, 2)}
            </pre>
          </TabsContent>
        </Tabs>
      </DialogContent>
    </Dialog>
  );
}

function Commands({ cluster }: { cluster: Cluster }) {
  const [language, setLanguage] = useState<CommandLanguage>("python");
  const [command, setCommand] = useState("print('hello')");
  const contexts = useRef(new Map<CommandLanguage, Promise<string>>());

  // Each context is a process on the server, so the dialog ends the ones it started.
  useEffect(() => {
    const started = contexts.current;
    return () => {
      for (const context of started.values()) {
        void context.then((id) => destroyContext(cluster.cluster_id, id)).catch(() => undefined);
      }
      started.clear();
    };
  }, [cluster.cluster_id]);

  const run = useMutation({
    mutationFn: async () => {
      const started = contexts.current;
      const context = started.get(language) ?? createContext(cluster.cluster_id, language);
      started.set(language, context);
      try {
        return await runCommand(cluster.cluster_id, await context, language, command);
      } catch (error) {
        // A restart of the cluster ends its contexts. The next command starts a new one.
        started.delete(language);
        throw error;
      }
    },
    onError: (error) => toast.error(errorMessage(error)),
  });

  return (
    <div className="space-y-3 pt-2">
      <div className="flex items-center gap-2">
        <Tabs value={language} onValueChange={(value) => setLanguage(value as CommandLanguage)}>
          <TabsList>
            <TabsTrigger value="python">Python</TabsTrigger>
            <TabsTrigger value="sql">SQL</TabsTrigger>
          </TabsList>
        </Tabs>
        <span className="text-xs text-muted-foreground">Variables stay until you close this window. No Spark.</span>
        <Button
          size="sm"
          className="ml-auto"
          onClick={() => run.mutate()}
          disabled={run.isPending || cluster.state !== "RUNNING" || !command.trim()}
        >
          {run.isPending ? <Loader2 className="size-3.5 animate-spin" /> : <Play className="size-3.5" />}
          Run
        </Button>
      </div>
      <Textarea
        aria-label="Command"
        rows={6}
        spellCheck={false}
        className="font-mono text-xs"
        value={command}
        onChange={(event) => setCommand(event.target.value)}
      />
      {run.data ? <CommandOutput results={run.data} /> : null}
    </div>
  );
}

function CommandOutput({ results }: { results: CommandResults }) {
  if (results.resultType === "table") {
    return (
      <div className="max-h-64 overflow-auto rounded-md border">
        <Table>
          <TableHeader>
            <TableRow>
              {(results.schema ?? []).map((column, index) => (
                <TableHead key={index}>{column.name}</TableHead>
              ))}
            </TableRow>
          </TableHeader>
          <TableBody>
            {((results.data as unknown[][] | undefined) ?? []).map((row, index) => (
              <TableRow key={index}>
                {row.map((value, position) => (
                  <TableCell key={position} className="font-mono text-xs">
                    {value === null ? "null" : String(value)}
                  </TableCell>
                ))}
              </TableRow>
            ))}
          </TableBody>
        </Table>
      </div>
    );
  }
  const failed = results.resultType === "error";
  const text = failed ? (results.cause ?? results.summary) : results.data;
  return (
    <pre
      className={
        failed
          ? "max-h-64 overflow-auto rounded-md border border-destructive/40 bg-destructive/10 p-3 font-mono text-xs text-destructive"
          : "max-h-64 overflow-auto rounded-md border bg-muted/40 p-3 font-mono text-xs"
      }
    >
      {typeof text === "string" ? text || "No output." : JSON.stringify(text, null, 2)}
    </pre>
  );
}

function Libraries({ cluster }: { cluster: Cluster }) {
  const queryClient = useQueryClient();
  const [text, setText] = useState("");
  const queryKey = ["cluster-libraries", cluster.cluster_id, cluster.state];
  const libraries = useQuery({ queryKey, queryFn: () => listLibraries(cluster.cluster_id) });

  const change = useMutation({
    mutationFn: ({ action, library }: { action: "install" | "uninstall"; library: Library }) =>
      changeLibrary(action, cluster.cluster_id, library),
    onSuccess: async (_data, { action }) => {
      await queryClient.invalidateQueries({ queryKey });
      setText("");
      toast.success(action === "install" ? "Library added" : "The next restart removes the library");
    },
    onError: (error) => toast.error(errorMessage(error)),
  });

  return (
    <div className="space-y-3 pt-2">
      <form
        className="flex gap-2"
        onSubmit={(event) => {
          event.preventDefault();
          if (text.trim()) change.mutate({ action: "install", library: parseLibrary(text) });
        }}
      >
        <Input
          aria-label="Library"
          value={text}
          onChange={(event) => setText(event.target.value)}
          placeholder="requests==2.32.3 or /Volumes/my_catalog/default/libs/my.whl"
        />
        <Button type="submit" variant="outline" disabled={!text.trim() || change.isPending}>
          <Plus className="size-3.5" />
          Add
        </Button>
      </form>
      {libraries.isError ? <p className="text-sm text-destructive">{errorMessage(libraries.error)}</p> : null}
      <ul className="max-h-64 divide-y overflow-auto rounded-md border">
        {(libraries.data ?? []).length === 0 ? (
          <li className="p-4 text-center text-sm text-muted-foreground">No libraries.</li>
        ) : (
          (libraries.data ?? []).map(({ library, status }) => (
            <li key={JSON.stringify(library)} className="flex items-center gap-2 px-3 py-1.5 text-sm">
              <span className="truncate font-mono text-xs">{libraryName(library)}</span>
              <Badge variant="outline" className="ml-auto">
                {status}
              </Badge>
              <Button
                variant="ghost"
                size="sm"
                onClick={() => change.mutate({ action: "uninstall", library })}
                aria-label={`Remove ${libraryName(library)}`}
              >
                <Trash2 className="size-3.5 text-destructive" />
              </Button>
            </li>
          ))
        )}
      </ul>
    </div>
  );
}

function Events({ cluster }: { cluster: Cluster }) {
  const events = useQuery({
    queryKey: ["cluster-events", cluster.cluster_id, cluster.state],
    queryFn: () => listClusterEvents(cluster.cluster_id),
  });
  if (events.isError) return <p className="text-sm text-destructive">{errorMessage(events.error)}</p>;
  return (
    <ul className="mt-2 max-h-72 divide-y overflow-auto rounded-md border">
      {(events.data ?? []).map((event, index) => (
        <li key={index} className="flex justify-between gap-4 px-3 py-1.5 text-xs">
          <span className="font-medium">{event.type}</span>
          <span className="text-muted-foreground tabular-nums">{new Date(event.timestamp).toLocaleString()}</span>
        </li>
      ))}
    </ul>
  );
}
