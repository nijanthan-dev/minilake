"use client";

import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { Copy, Loader2, Play, Plus, RefreshCw, Send, Square, Trash2 } from "lucide-react";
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
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from "@/components/ui/table";
import { errorMessage } from "@/lib/api/client";
import {
  createTopic,
  deleteTopic,
  getBroker,
  listTopics,
  readMessages,
  sendMessage,
  startBroker,
  stopBroker,
} from "@/lib/api/kafka";
import type { KafkaBroker } from "@/lib/api/types";

function stateVariant(state: KafkaBroker["state"]) {
  if (state === "RUNNING" || state === "EXTERNAL") return "secondary" as const;
  if (state === "FAILED") return "destructive" as const;
  return "outline" as const;
}

export default function KafkaPage() {
  const queryClient = useQueryClient();
  const [creating, setCreating] = useState(false);
  const [name, setName] = useState("");
  const [partitions, setPartitions] = useState("1");
  const [topic, setTopic] = useState<string | null>(null);
  const [key, setKey] = useState("");
  const [value, setValue] = useState("");

  const broker = useQuery({
    queryKey: ["kafka"],
    queryFn: getBroker,
    // The broker becomes RUNNING by itself, so poll while it starts.
    refetchInterval: (current) => (current.state.data?.state === "PENDING" ? 1000 : 10000),
  });
  const state = broker.data?.state;
  const isUp = state === "RUNNING" || state === "EXTERNAL";
  const topics = useQuery({
    queryKey: ["kafka-topics"],
    queryFn: listTopics,
    enabled: isUp,
    refetchInterval: 5000,
  });
  const shown = isUp ? topic : null;
  const messages = useQuery({
    queryKey: ["kafka-messages", shown],
    queryFn: () => readMessages(shown as string),
    enabled: shown !== null,
    staleTime: 0,
    refetchInterval: 5000,
  });

  const onError = (error: unknown) => toast.error(errorMessage(error));
  const refresh = async () => {
    await queryClient.invalidateQueries({ queryKey: ["kafka"] });
    await queryClient.invalidateQueries({ queryKey: ["kafka-topics"] });
    await queryClient.invalidateQueries({ queryKey: ["kafka-messages"] });
  };

  const start = useMutation({ mutationFn: startBroker, onSuccess: refresh, onError });
  const stop = useMutation({ mutationFn: stopBroker, onSuccess: refresh, onError });
  const create = useMutation({
    mutationFn: () => createTopic({ name: name.trim(), partitions: Number(partitions) }),
    onSuccess: async () => {
      setCreating(false);
      setTopic(name.trim());
      setName("");
      await refresh();
    },
    onError,
  });
  const remove = useMutation({
    mutationFn: deleteTopic,
    onSuccess: async (_data, removed) => {
      if (removed === topic) setTopic(null);
      await refresh();
      toast.success("Topic deleted");
    },
    onError,
  });
  const send = useMutation({
    mutationFn: () => sendMessage(shown as string, { value, key: key || undefined }),
    onSuccess: async () => {
      setValue("");
      await refresh();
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

  const addresses = [
    { label: "In jobs, notebooks and pipelines", address: broker.data?.bootstrap_servers },
    { label: "On this computer", address: broker.data?.local_bootstrap_servers },
  ];

  return (
    <WorkspaceShell title="Kafka">
      <div className="flex shrink-0 items-center gap-2 border-b px-3 py-2">
        <Button variant="ghost" size="sm" onClick={() => void refresh()}>
          <RefreshCw className="size-3.5" />
          Refresh
        </Button>
        {state === "RUNNING" ? (
          <Button variant="outline" size="sm" onClick={() => stop.mutate()} disabled={stop.isPending}>
            <Square className="size-3.5" />
            Stop
          </Button>
        ) : state === "EXTERNAL" ? null : (
          <Button
            variant="outline"
            size="sm"
            onClick={() => start.mutate()}
            disabled={!state || state === "PENDING" || state === "UNAVAILABLE" || start.isPending}
          >
            {state === "PENDING" ? <Loader2 className="size-3.5 animate-spin" /> : <Play className="size-3.5" />}
            Start
          </Button>
        )}
        <Button variant="outline" size="sm" onClick={() => setCreating(true)} disabled={!isUp}>
          <Plus className="size-3.5" />
          New topic
        </Button>
        {state ? (
          <Badge variant={stateVariant(state)} className="ml-auto">
            {state}
          </Badge>
        ) : null}
      </div>

      <div className="shrink-0 space-y-2 border-b bg-muted/40 px-3 py-2 text-xs text-muted-foreground">
        <p>
          {state === "EXTERNAL"
            ? "MiniLake uses your own broker from MINILAKE_KAFKA_BOOTSTRAP_SERVERS."
            : `A real Apache Kafka broker on this machine. ${
                broker.data?.keeps_data ? "Its topics stay after a stop." : "A stop deletes its topics."
              }`}
        </p>
        {broker.isError ? <p className="text-destructive">{errorMessage(broker.error)}</p> : null}
        {broker.data?.state_message ? (
          <p className={state === "FAILED" ? "break-words text-destructive" : undefined}>{broker.data.state_message}</p>
        ) : null}
        {isUp
          ? addresses.map(({ label, address }) =>
              address ? (
                <p key={label}>
                  {label}:{" "}
                  <button
                    type="button"
                    className="inline-flex items-center gap-1.5 font-mono text-foreground hover:underline"
                    onClick={() => copy(address)}
                    aria-label={`Copy ${address}`}
                  >
                    {address}
                    <Copy className="size-3 text-muted-foreground" />
                  </button>
                </p>
              ) : null,
            )
          : null}
      </div>

      <div className="grid min-h-0 flex-1 overflow-auto md:grid-cols-[minmax(260px,2fr)_3fr]">
        <section aria-label="Topics" className="border-b md:border-r md:border-b-0">
          {topics.isError && isUp ? (
            <p className="p-3 text-sm text-destructive">{errorMessage(topics.error)}</p>
          ) : null}
          <Table>
            <TableHeader>
              <TableRow>
                <TableHead>Topic</TableHead>
                <TableHead className="w-[90px] text-right">Partitions</TableHead>
                <TableHead className="w-[90px] text-right">Messages</TableHead>
                <TableHead className="w-[50px]" />
              </TableRow>
            </TableHeader>
            <TableBody>
              {!isUp || (topics.data ?? []).length === 0 ? (
                <TableRow>
                  <TableCell colSpan={4} className="py-10 text-center text-muted-foreground">
                    {isUp ? "No topics yet." : "Start Kafka to see its topics."}
                  </TableCell>
                </TableRow>
              ) : (
                (topics.data ?? []).map((item) => (
                  <TableRow key={item.name} data-state={item.name === shown ? "selected" : undefined}>
                    <TableCell className="whitespace-normal break-all">
                      <button type="button" className="text-left hover:underline" onClick={() => setTopic(item.name)}>
                        {item.name}
                      </button>
                    </TableCell>
                    <TableCell className="text-right tabular-nums">{item.partitions}</TableCell>
                    <TableCell className="text-right tabular-nums">{item.messages}</TableCell>
                    <TableCell>
                      <Button
                        variant="ghost"
                        size="sm"
                        onClick={() => remove.mutate(item.name)}
                        disabled={remove.isPending}
                        aria-label={`Delete ${item.name}`}
                      >
                        <Trash2 className="size-3.5 text-destructive" />
                      </Button>
                    </TableCell>
                  </TableRow>
                ))
              )}
            </TableBody>
          </Table>
        </section>

        <section aria-label="Messages" className="min-w-0">
          {shown === null ? (
            <p className="p-6 text-center text-sm text-muted-foreground">Choose a topic to see its messages.</p>
          ) : (
            <>
              <form
                className="flex flex-wrap items-end gap-2 border-b p-3"
                onSubmit={(event) => {
                  event.preventDefault();
                  send.mutate();
                }}
              >
                <div className="grid w-28 gap-1">
                  <Label htmlFor="kafka-key">Key</Label>
                  <Input id="kafka-key" value={key} onChange={(event) => setKey(event.target.value)} />
                </div>
                <div className="grid min-w-40 flex-1 gap-1">
                  <Label htmlFor="kafka-value">Value</Label>
                  <Input
                    id="kafka-value"
                    value={value}
                    onChange={(event) => setValue(event.target.value)}
                    placeholder='{"id": 1}'
                  />
                </div>
                <Button type="submit" size="sm" disabled={!value || send.isPending}>
                  <Send className="size-3.5" />
                  Send
                </Button>
              </form>
              {messages.isError ? (
                <p className="p-3 text-sm text-destructive">{errorMessage(messages.error)}</p>
              ) : (
                <Table>
                  <TableHeader>
                    <TableRow>
                      <TableHead className="w-[170px]">Time</TableHead>
                      <TableHead className="w-[110px]">Partition</TableHead>
                      <TableHead className="w-[90px]">Offset</TableHead>
                      <TableHead>Key</TableHead>
                      <TableHead>Value</TableHead>
                    </TableRow>
                  </TableHeader>
                  <TableBody>
                    {(messages.data ?? []).length === 0 ? (
                      <TableRow>
                        <TableCell colSpan={5} className="py-10 text-center text-muted-foreground">
                          {messages.isLoading ? "Loading…" : "No messages yet."}
                        </TableCell>
                      </TableRow>
                    ) : (
                      (messages.data ?? []).map((message) => (
                        <TableRow key={`${message.partition}-${message.offset}`}>
                          <TableCell className="text-xs tabular-nums">
                            {message.timestamp ? new Date(message.timestamp).toLocaleString() : "-"}
                          </TableCell>
                          <TableCell className="tabular-nums">{message.partition}</TableCell>
                          <TableCell className="tabular-nums">{message.offset}</TableCell>
                          <TableCell className="font-mono text-xs break-all whitespace-normal">
                            {message.key ?? "-"}
                          </TableCell>
                          <TableCell className="font-mono text-xs break-all whitespace-normal">
                            {message.value ?? "-"}
                            {message.encoding === "base64" ? (
                              <span className="ml-2 text-muted-foreground">(base64)</span>
                            ) : null}
                          </TableCell>
                        </TableRow>
                      ))
                    )}
                  </TableBody>
                </Table>
              )}
            </>
          )}
        </section>
      </div>

      <Dialog open={creating} onOpenChange={setCreating}>
        <DialogContent>
          <DialogHeader>
            <DialogTitle>New topic</DialogTitle>
            <DialogDescription>A program that sends to a topic that does not exist also makes it.</DialogDescription>
          </DialogHeader>
          <div className="grid gap-4 py-2">
            <div className="grid gap-2">
              <Label htmlFor="kafka-topic">Name</Label>
              <Input
                id="kafka-topic"
                value={name}
                onChange={(event) => setName(event.target.value)}
                placeholder="orders"
              />
            </div>
            <div className="grid gap-2">
              <Label htmlFor="kafka-partitions">Partitions</Label>
              <Input
                id="kafka-partitions"
                type="number"
                min={1}
                max={100}
                value={partitions}
                onChange={(event) => setPartitions(event.target.value)}
              />
            </div>
          </div>
          <DialogFooter>
            <Button variant="outline" onClick={() => setCreating(false)}>
              Cancel
            </Button>
            <Button onClick={() => create.mutate()} disabled={!name.trim() || create.isPending}>
              Create
            </Button>
          </DialogFooter>
        </DialogContent>
      </Dialog>
    </WorkspaceShell>
  );
}
