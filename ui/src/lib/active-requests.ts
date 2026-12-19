/**
 * The newest request of each editor tab.
 *
 * At module level, so a run that started before the user went to another page can still be
 * canceled after the return.
 */
const active = new Map<string, AbortController>();

export interface ActiveRequest {
  signal: AbortSignal;
  /** False as soon as a newer request took over: the outcome of this one no longer counts. */
  isCurrent: () => boolean;
  finish: () => void;
}

/** Abort the previous request under this key and register a new one. */
export function startRequest(key: string): ActiveRequest {
  active.get(key)?.abort();
  const controller = new AbortController();
  active.set(key, controller);
  const isCurrent = () => active.get(key) === controller;
  return {
    signal: controller.signal,
    isCurrent,
    finish: () => {
      if (isCurrent()) active.delete(key);
    },
  };
}

export function abortRequest(key: string): void {
  active.get(key)?.abort();
}
