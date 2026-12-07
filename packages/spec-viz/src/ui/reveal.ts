import { scrollBehavior } from "./motion.ts";

/** A part of the screen from top to bottom, in pixels. */
export interface Span {
  top: number;
  bottom: number;
}

/**
 * How far to scroll down (negative: up) so that `span` shows in `view`; 0 when it shows. A span taller than the view
 * shows from its top.
 */
export function revealDelta(span: Span, view: Span): number {
  if (span.top < view.top) return span.top - view.top;
  if (span.bottom > view.bottom) return Math.min(span.bottom - view.bottom, span.top - view.top);
  return 0;
}

/** Room left between the elements and the edge of the view. */
const margin = 8;

/**
 * Scrolls the page so that the elements show together, below the sticky header and bars (the page's
 * `scroll-padding-top`), moving as the motion setting allows.
 */
export function reveal(elements: HTMLElement[]): void {
  const rects = elements.map((element) => element.getBoundingClientRect());
  if (rects.length === 0) return;
  const span = {
    top: Math.min(...rects.map((rect) => rect.top)),
    bottom: Math.max(...rects.map((rect) => rect.bottom)),
  };
  const inset = Number.parseFloat(getComputedStyle(document.documentElement).scrollPaddingTop) || 0;
  const delta = revealDelta(span, { top: inset + margin, bottom: window.innerHeight - margin });
  if (delta !== 0) window.scrollBy({ top: delta, behavior: scrollBehavior() });
}
