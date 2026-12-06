import { useSyncExternalStore } from "react";

/** The element under the mouse, with its description and where it is on the screen. */
export interface Hovered {
  id: string;
  title: string;
  /** The description as HTML (LikeC4 renders the Markdown of the model). */
  html: string;
  rect: DOMRect;
}

let current: Hovered | undefined;
const listeners = new Set<() => void>();

const emit = () => {
  for (const listener of listeners) listener();
};

export function showHovered(hovered: Hovered): void {
  current = hovered;
  emit();
}

export function hideHovered(id?: string): void {
  if (!current || (id !== undefined && current.id !== id)) return;
  current = undefined;
  emit();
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
