import { useCallback, useEffect, useState } from "react";

export function usePath(): [string, (path: string) => void] {
  const [path, setPath] = useState(() => location.pathname);
  useEffect(() => {
    const onPop = () => setPath(location.pathname);
    addEventListener("popstate", onPop);
    return () => removeEventListener("popstate", onPop);
  }, []);
  const navigate = useCallback((next: string) => {
    if (next === location.pathname) return;
    history.pushState(null, "", next);
    setPath(next);
  }, []);
  return [path, navigate];
}
