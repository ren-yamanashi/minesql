import { useSyncExternalStore } from "react";

export type Route = { page: string; params: URLSearchParams };

export type Params = Record<string, string | undefined>;

export function parseHash(hash: string): Route {
  const [path = "", query = ""] = hash.replace(/^#\/?/, "").split("?");
  return { page: path, params: new URLSearchParams(query) };
}

export function href(page: string, params: Params = {}): string {
  const query = new URLSearchParams();
  for (const [name, value] of Object.entries(params)) {
    if (value !== undefined) query.set(name, value);
  }
  const text = query.toString();
  return text === "" ? `#/${page}` : `#/${page}?${text}`;
}

/** The hash of the current route with the given params replaced, and removed when undefined. */
export function hrefWith(route: Route, changes: Params): string {
  const params: Params = Object.fromEntries(route.params);
  return href(route.page, { ...params, ...changes });
}

/** Changes the hash without a new entry in the history. */
export function replaceHash(hash: string): void {
  window.history.replaceState(null, "", hash);
  // The browser does not tell of this change, unlike one made by a link
  window.dispatchEvent(new HashChangeEvent("hashchange"));
}

function subscribe(onChange: () => void): () => void {
  window.addEventListener("hashchange", onChange);
  return () => window.removeEventListener("hashchange", onChange);
}

export function useRoute(): Route {
  const hash = useSyncExternalStore(subscribe, () => window.location.hash);
  return parseHash(hash);
}
