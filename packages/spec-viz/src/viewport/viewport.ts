import { useSyncExternalStore } from "react";

/** The ranges of the screen's width the site is laid out for, from the narrowest. */
export type Viewport = "narrow" | "medium" | "wide";

/**
 * The width (CSS px) at which each range starts; `narrow` starts at 0. The `@media` of the CSS use these widths
 * (src/styles/viewport.css for the tokens, src/styles/chrome.css for the frame, src/styles/beside.css for the parts
 * laid side by side).
 */
export const viewportStarts = { medium: 640, wide: 1024 } as const;

/** The range a screen `width` CSS px wide is in. */
export function viewportAt(width: number): Viewport {
  if (width >= viewportStarts.wide) return "wide";
  if (width >= viewportStarts.medium) return "medium";
  return "narrow";
}

const listeners = new Set<() => void>();
let watched: Viewport | undefined;

// One listener for the whole app, added on the first use: the components never watch the window themselves.
function watch(): void {
  if (watched !== undefined) return;
  watched = viewportAt(innerWidth);
  addEventListener(
    "resize",
    () => {
      const next = viewportAt(innerWidth);
      if (next === watched) return;
      watched = next;
      for (const listener of listeners) listener();
    },
    { passive: true },
  );
}

/** The range of the screen's width now; the component renders again when the screen moves to another range. */
export function useViewport(): Viewport {
  return useSyncExternalStore(
    (listener) => {
      watch();
      listeners.add(listener);
      return () => listeners.delete(listener);
    },
    () => viewportAt(innerWidth),
  );
}
