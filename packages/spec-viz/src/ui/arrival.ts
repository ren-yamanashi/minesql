import { useEffect } from "react";
import { arrive } from "./jump.ts";
import { reveal } from "./reveal.ts";

/** The id of the element that holds a drawing of the page, by the drawing's id. */
export function drawingAnchor(drawing: string): string {
  return `drawing-${encodeURIComponent(drawing)}`;
}

let requested: string | undefined;

/** Asks the page moved to next to bring the element `id` into view and move the focus to it. */
export function requestArrival(id: string): void {
  requested = id;
}

/** The element asked for by requestArrival, once: the request is then forgotten. */
export function takeRequestedArrival(): string | undefined {
  const id = requested;
  requested = undefined;
  return id;
}

/** What the reader does to move the page or the focus, after which the page no longer keeps an element in view. */
const moves = ["wheel", "touchstart", "keydown", "pointerdown"] as const;

/**
 * On the page at `path`, once it is shown, brings the element asked for by requestArrival into view and moves the focus
 * to it, as a jump inside a page does. The drawings drawn after the page is shown grow the page and move the element:
 * it is brought into view again each time, until the reader moves the page or leaves it.
 */
export function useArrival(path: string): void {
  useEffect(() => {
    const id = takeRequestedArrival();
    const target = id === undefined ? null : document.getElementById(id);
    if (!target) return undefined;
    arrive(target);
    const observer = new ResizeObserver(() => reveal([target]));
    observer.observe(document.body);
    const stop = () => {
      observer.disconnect();
      for (const move of moves) removeEventListener(move, stop);
    };
    for (const move of moves) addEventListener(move, stop, { passive: true });
    return stop;
  }, [path]);
}
