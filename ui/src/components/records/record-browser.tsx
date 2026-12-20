"use client";

import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { Braces, Loader2, Play, Plus, RefreshCw, Trash2 } from "lucide-react";
import { useState } from "react";
import { toast } from "sonner";

import { WorkspaceShell } from "@/components/layout/workspace-shell";
import {
  AlertDialog,
  AlertDialogAction,
  AlertDialogCancel,
  AlertDialogContent,
  AlertDialogDescription,
  AlertDialogFooter,
  AlertDialogHeader,
  AlertDialogTitle,
} from "@/components/ui/alert-dialog";
import { Button } from "@/components/ui/button";
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from "@/components/ui/dialog";
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from "@/components/ui/table";
import { Tabs, TabsList, TabsTrigger } from "@/components/ui/tabs";
import { Textarea } from "@/components/ui/textarea";
import { errorMessage } from "@/lib/api/client";
import { createRecord, deleteRecord, listRecords, startRecord } from "@/lib/api/records";
import { type ApiRecord, type RecordKind, cellText, fieldOf, titleOf } from "@/lib/record-kinds";

const asText = (value: unknown) => JSON.stringify(value, null, 2);

/** A page for objects that only need a list, a create and a delete. Each kind is one tab. */
export function RecordBrowser({ title, kinds }: { title: string; kinds: RecordKind[] }) {
  const queryClient = useQueryClient();
  const [kindId, setKindId] = useState(kinds[0].id);
  const [shown, setShown] = useState<ApiRecord | null>(null);
  const [draft, setDraft] = useState<string | null>(null);
  const [pendingDelete, setPendingDelete] = useState<ApiRecord | null>(null);

  const kind = kinds.find((item) => item.id === kindId) ?? kinds[0];
  const records = useQuery({ queryKey: ["records", kind.id], queryFn: () => listRecords(kind) });
  const found = records.data ?? [];

  const onError = (error: unknown) => toast.error(errorMessage(error));
  const refresh = () => queryClient.invalidateQueries({ queryKey: ["records", kind.id] });

  const create = useMutation({
    mutationFn: (text: string) => createRecord(kind, JSON.parse(text) as ApiRecord),
    onSuccess: async (created) => {
      await refresh();
      setDraft(null);
      // Some values come back only once, for example the text of a token.
      setShown(created);
      toast.success(`Created the ${kind.singular}`);
    },
    onError,
  });

  const remove = useMutation({
    mutationFn: (record: ApiRecord) => deleteRecord(kind, record),
    onSuccess: async () => {
      await refresh();
      setPendingDelete(null);
      toast.success(`Deleted the ${kind.singular}`);
    },
    onError,
  });

  const start = useMutation({
    mutationFn: (record: ApiRecord) => startRecord(kind, record),
    onSuccess: async () => {
      await refresh();
      toast.success(`Started the ${kind.singular}`);
    },
    onError,
  });

  return (
    <WorkspaceShell title={title}>
      <div className="flex shrink-0 flex-wrap items-center gap-2 border-b px-3 py-2">
        <Tabs value={kind.id} onValueChange={(value) => setKindId(String(value))}>
          <TabsList>
            {kinds.map((item) => (
              <TabsTrigger key={item.id} value={item.id}>
                {item.label}
              </TabsTrigger>
            ))}
          </TabsList>
        </Tabs>
        <Button variant="ghost" size="sm" onClick={() => records.refetch()}>
          <RefreshCw className="size-3.5" />
          Refresh
        </Button>
        {kind.template ? (
          <Button variant="outline" size="sm" onClick={() => setDraft(asText(kind.template))}>
            <Plus className="size-3.5" />
            New {kind.singular}
          </Button>
        ) : null}
        <span className="ml-auto text-xs text-muted-foreground tabular-nums">{found.length} found</span>
      </div>

      {kind.note ? (
        <p className="shrink-0 border-b bg-muted/40 px-3 py-2 text-xs text-muted-foreground">{kind.note}</p>
      ) : null}

      <div className="min-h-0 flex-1 overflow-auto">
        {records.isLoading ? (
          <div className="flex h-full items-center justify-center text-sm text-muted-foreground">
            <Loader2 className="mr-2 size-4 animate-spin" />
            Loading…
          </div>
        ) : records.isError ? (
          <div className="p-4 text-sm text-destructive">{errorMessage(records.error)}</div>
        ) : (
          <Table>
            <TableHeader className="sticky top-0 bg-background">
              <TableRow>
                <TableHead className="w-[240px]">Name</TableHead>
                {kind.columns.map((column) => (
                  <TableHead key={column.field}>{column.label}</TableHead>
                ))}
                <TableHead className="w-[90px]" />
              </TableRow>
            </TableHeader>
            <TableBody>
              {found.length === 0 ? (
                <TableRow>
                  <TableCell colSpan={kind.columns.length + 2} className="py-10 text-center text-muted-foreground">
                    Nothing here yet.
                  </TableCell>
                </TableRow>
              ) : (
                found.map((record) => (
                  <TableRow key={String(record[kind.key])}>
                    <TableCell className="font-medium">{titleOf(kind, record)}</TableCell>
                    {kind.columns.map((column) => {
                      const text = cellText(fieldOf(record, column.field));
                      return (
                        <TableCell key={column.field} className="max-w-[320px] truncate text-xs" title={text}>
                          {text}
                        </TableCell>
                      );
                    })}
                    <TableCell>
                      <div className="flex justify-end gap-1">
                        {kind.start ? (
                          <Button
                            variant="ghost"
                            size="sm"
                            onClick={() => start.mutate(record)}
                            disabled={start.isPending}
                            aria-label={kind.start.label}
                            title={kind.start.label}
                          >
                            <Play className="size-3.5" />
                          </Button>
                        ) : null}
                        <Button variant="ghost" size="sm" onClick={() => setShown(record)} aria-label="Show as JSON">
                          <Braces className="size-3.5" />
                        </Button>
                        <Button variant="ghost" size="sm" onClick={() => setPendingDelete(record)} aria-label="Delete">
                          <Trash2 className="size-3.5 text-destructive" />
                        </Button>
                      </div>
                    </TableCell>
                  </TableRow>
                ))
              )}
            </TableBody>
          </Table>
        )}
      </div>

      <Dialog open={shown !== null} onOpenChange={(open) => !open && setShown(null)}>
        <DialogContent className="sm:max-w-2xl">
          <DialogHeader>
            <DialogTitle>{shown ? titleOf(kind, shown) : ""}</DialogTitle>
            <DialogDescription>The {kind.singular} as the API returns it.</DialogDescription>
          </DialogHeader>
          <pre className="max-h-[60vh] overflow-auto rounded-md border bg-muted/40 p-3 font-mono text-xs">
            {asText(shown)}
          </pre>
        </DialogContent>
      </Dialog>

      <Dialog open={draft !== null} onOpenChange={(open) => !open && setDraft(null)}>
        <DialogContent className="sm:max-w-2xl">
          <DialogHeader>
            <DialogTitle>New {kind.singular}</DialogTitle>
            <DialogDescription>
              The body of the request POST {kind.createPath ?? kind.path}. Change the example.
            </DialogDescription>
          </DialogHeader>
          <Textarea
            aria-label="Request body"
            rows={14}
            spellCheck={false}
            className="font-mono text-xs"
            value={draft ?? ""}
            onChange={(event) => setDraft(event.target.value)}
          />
          <DialogFooter>
            <Button variant="outline" onClick={() => setDraft(null)}>
              Cancel
            </Button>
            <Button onClick={() => create.mutate(draft ?? "")} disabled={create.isPending}>
              Create
            </Button>
          </DialogFooter>
        </DialogContent>
      </Dialog>

      <AlertDialog open={pendingDelete !== null} onOpenChange={(open) => !open && setPendingDelete(null)}>
        <AlertDialogContent>
          <AlertDialogHeader>
            <AlertDialogTitle>Delete the {kind.singular}?</AlertDialogTitle>
            <AlertDialogDescription>
              “{pendingDelete ? titleOf(kind, pendingDelete) : ""}” will be removed. This cannot be undone.
            </AlertDialogDescription>
          </AlertDialogHeader>
          <AlertDialogFooter>
            <AlertDialogCancel>Cancel</AlertDialogCancel>
            <AlertDialogAction onClick={() => pendingDelete && remove.mutate(pendingDelete)}>Delete</AlertDialogAction>
          </AlertDialogFooter>
        </AlertDialogContent>
      </AlertDialog>
    </WorkspaceShell>
  );
}
