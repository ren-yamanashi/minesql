import { useCallback, useEffect, useLayoutEffect, useRef, useState } from "react";

/** Shows the path `to` in place of `from` by calling `show`. */
export type ChangePath = (from: string, to: string, show: () => void) => void;

/** The URL path of the page at `path` (`/`, `/<slug>`) under the site's base (`/`, `/minesql/`). */
export function pageUrl(path: string, base: string = import.meta.env.BASE_URL): string {
  return base.replace(/\/$/, "") + path;
}

/** The page path (`/`, `/<slug>`) of the URL path `pathname` under the site's base (`/`, `/minesql/`). */
export function pagePath(pathname: string, base: string = import.meta.env.BASE_URL): string {
  const root = base.replace(/\/$/, "");
  const rest = pathname.startsWith(root) ? pathname.slice(root.length) : pathname;
  // The build writes `/<slug>/index.html`, which a static host also serves at `/<slug>/`.
  return rest.replace(/\/+$/, "") || "/";
}

/**
 * The path of the page shown, and a function to move to another path. A page moved to by the function is shown from
 * its top; one moved to by the browser's back and forward is left where the browser puts it.
 */
export function usePath(change: ChangePath): [string, (path: string) => void] {
  const [path, setPath] = useState(() => pagePath(location.pathname));
  const shown = useRef(path);
  const pushed = useRef(false);
  // Before the new page is painted, and inside the update of a view transition, so that it is captured at its top.
  useLayoutEffect(() => {
    if (!pushed.current) return;
    pushed.current = false;
    scrollTo({ top: 0, left: 0, behavior: "instant" });
  }, [path]);
  const moveTo = useCallback(
    (next: string) => {
      const from = shown.current;
      shown.current = next;
      change(from, next, () => setPath(next));
    },
    [change],
  );
  useEffect(() => {
    const onPop = () => moveTo(pagePath(location.pathname));
    addEventListener("popstate", onPop);
    return () => removeEventListener("popstate", onPop);
  }, [moveTo]);
  const navigate = useCallback(
    (next: string) => {
      if (next === pagePath(location.pathname)) return;
      history.pushState(null, "", pageUrl(next));
      pushed.current = true;
      moveTo(next);
    },
    [moveTo],
  );
  return [path, navigate];
}
