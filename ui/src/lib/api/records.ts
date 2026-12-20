import { type ApiRecord, type RecordKind, removeRequest, startRequest } from "../record-kinds";
import { apiFetch } from "./client";

/** Every record of a kind. It reads each page, because a list can have more than one. */
export async function listRecords(kind: RecordKind): Promise<ApiRecord[]> {
  const all: ApiRecord[] = [];
  let pageToken: string | undefined;
  do {
    const page = await apiFetch<ApiRecord>(kind.path, { query: { [kind.pageParam ?? "page_token"]: pageToken } });
    all.push(...((page[kind.itemsKey] as ApiRecord[] | undefined) ?? []));
    pageToken = (page.next_page_token as string | undefined) || undefined;
  } while (pageToken);
  return all;
}

export function createRecord(kind: RecordKind, body: ApiRecord): Promise<ApiRecord> {
  return apiFetch<ApiRecord>(kind.createPath ?? kind.path, { method: "POST", body });
}

export function deleteRecord(kind: RecordKind, record: ApiRecord): Promise<unknown> {
  return apiFetch(...removeRequest(kind, record));
}

export function startRecord(kind: RecordKind, record: ApiRecord): Promise<unknown> {
  return apiFetch(...startRequest(kind, record));
}
