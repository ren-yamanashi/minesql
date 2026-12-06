import { useSyncExternalStore } from "react";

/** The element under the mouse or with the focus, with its description and where it is on the screen. */
export interface Hovered {
  id: string;
  title: string;
  /** The description as HTML (LikeC4 renders the Markdown of the model). */
  html: string;
  rect: DOMRect;
}

/** How long the description stays after the mouse leaves its element or itself, for the mouse to move onto it. */
const leaveMilliseconds = 300;

let current: Hovered | undefined;
// While the description shown is going: the timer that takes it away, and the element the mouse has come onto since,
// whose description takes its place. On the way to a description the mouse can cross another element (the element of
// a diagram that contains the one described), which would otherwise take its place at once.
let leaving: ReturnType<typeof setTimeout> | undefined;
let next: Hovered | undefined;
let held = false;
const listeners = new Set<() => void>();

const emit = () => {
  for (const listener of listeners) listener();
};

const stay = () => {
  clearTimeout(leaving);
  leaving = undefined;
  next = undefined;
};

/** Shows the description of the element at once (the element has the focus). */
export function showHovered(hovered: Hovered): void {
  stay();
  current = hovered;
  emit();
}

/** Shows the description of the element the mouse has come onto, once the description the mouse is leaving has gone. */
export function enterHovered(hovered: Hovered): void {
  if (leaving !== undefined && current?.id !== hovered.id) next = hovered;
  else showHovered(hovered);
}

export function hideHovered(id?: string): void {
  if (!current || (id !== undefined && current.id !== id)) return;
  stay();
  held = false;
  current = undefined;
  emit();
}

/**
 * Takes the description away after a moment, unless the mouse comes onto it (keepHovered) or back onto its element
 * before; not while the mouse is on it.
 */
export function leaveHovered(id: string): void {
  if (next?.id === id) next = undefined;
  if (current?.id !== id || held) return;
  clearTimeout(leaving);
  leaving = setTimeout(() => {
    leaving = undefined;
    current = next;
    next = undefined;
    emit();
  }, leaveMilliseconds);
}

/** Keeps the description shown while the mouse is on it, until releaseHovered. */
export function keepHovered(): void {
  held = true;
  stay();
}

/** The mouse has left the description: it goes as it does after the mouse leaves its element. */
export function releaseHovered(id: string): void {
  held = false;
  leaveHovered(id);
}

export function useHovered(): Hovered | undefined {
  return useSyncExternalStore(
    (listener) => {
      listeners.add(listener);
      return () => listeners.delete(listener);
    },
    () => current,
  );
}
