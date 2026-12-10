import { useEffect, useSyncExternalStore } from "react";
import { moveFocusTo } from "./focus.ts";
import { reveal } from "./reveal.ts";

/** A move the reader made from a control (`from`, the id of its element) to a part of the page (`to`, its id). */
export interface Jump {
  from: string;
  to: string;
}

/** The jumps after one more; the same jump made twice in a row is kept once. */
export function withJump(jumps: Jump[], jump: Jump): Jump[] {
  const last = jumps.at(-1);
  return last?.from === jump.from && last.to === jump.to ? jumps : [...jumps, jump];
}

/** The last jump when it went to `to`, and the jumps without it; nothing to go back by otherwise. */
export function lastJumpTo(jumps: Jump[], to: string): { jump: Jump; rest: Jump[] } | undefined {
  const jump = jumps.at(-1);
  return jump?.to === to ? { jump, rest: jumps.slice(0, -1) } : undefined;
}

/** The jumps without those from or to an element of `ids` (the elements of a drawing that is gone). */
export function withoutJumps(jumps: Jump[], ids: Set<string>): Jump[] {
  return jumps.filter((jump) => !ids.has(jump.from) && !ids.has(jump.to));
}

let jumps: Jump[] = [];
const listeners = new Set<() => void>();
const set = (next: Jump[]) => {
  if (next === jumps) return;
  jumps = next;
  for (const listener of listeners) listener();
};
const subscribe = (listener: () => void) => {
  listeners.add(listener);
  return () => listeners.delete(listener);
};

/** Brings the element into view and moves the focus to it. */
export function arrive(element: HTMLElement): void {
  moveFocusTo(element);
  reveal([element]);
}

/** Moves the focus and the view from the element `from` to the element `to`, so that the reader can go back from there. */
export function jumpTo(from: string, to: string): void {
  const target = document.getElementById(to);
  if (!target) return;
  set(withJump(jumps, { from, to }));
  arrive(target);
}

/**
 * The element the reader can go back to from the part of the page `to` (the last jump went there), with the function
 * that goes back to it; undefined when the last jump went elsewhere. The jumps from and to the elements of `ids` are
 * forgotten when the part goes away.
 */
export function useJumpBack(to: string, ids: string[]): { from: string; back: () => void } | undefined {
  const all = useSyncExternalStore(subscribe, () => jumps);
  const key = ids.join(" ");
  useEffect(() => () => set(withoutJumps(jumps, new Set(key.split(" ")))), [key]);
  const found = lastJumpTo(all, to);
  if (!found) return undefined;
  return {
    from: found.jump.from,
    back: () => {
      set(found.rest);
      const origin = document.getElementById(found.jump.from);
      if (origin) arrive(origin);
    },
  };
}
