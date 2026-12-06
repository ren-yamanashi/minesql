import { useCallback, useEffect, useRef, useState } from "react";

/** Shows the path `to` in place of `from` by calling `show`. */
export type ChangePath = (from: string, to: string, show: () => void) => void;

/** The path of the page shown, and a function to move to another path. */
export function usePath(change: ChangePath): [string, (path: string) => void] {
  const [path, setPath] = useState(() => location.pathname);
  const shown = useRef(path);
  const moveTo = useCallback(
    (next: string) => {
      const from = shown.current;
      shown.current = next;
      change(from, next, () => setPath(next));
    },
    [change],
  );
  useEffect(() => {
    const onPop = () => moveTo(location.pathname);
    addEventListener("popstate", onPop);
    return () => removeEventListener("popstate", onPop);
  }, [moveTo]);
  const navigate = useCallback(
    (next: string) => {
      if (next === location.pathname) return;
      history.pushState(null, "", next);
      moveTo(next);
    },
    [moveTo],
  );
  return [path, navigate];
}
