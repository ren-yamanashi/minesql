import { useSyncExternalStore } from "react";
import { type Scheme, shownScheme, storedScheme, storeScheme } from "./scheme.ts";

const storage = () => localStorage;
const osDark = matchMedia("(prefers-color-scheme: dark)");
const listeners = new Set<() => void>();
let chosen = storedScheme(storage);

const current = (): Scheme => shownScheme(chosen, osDark.matches);

// The styles pick their colors by the root's color-scheme (styles/colors.css).
function apply() {
  document.documentElement.dataset["scheme"] = current();
  for (const listener of listeners) listener();
}

apply();
osDark.addEventListener("change", apply);

/** Shows the site in `scheme`, and keeps the choice for the next visits. */
export function chooseScheme(scheme: Scheme): void {
  chosen = scheme;
  storeScheme(storage, scheme);
  apply();
}

/** The scheme the site is shown in. */
export function useScheme(): Scheme {
  return useSyncExternalStore((listener) => {
    listeners.add(listener);
    return () => listeners.delete(listener);
  }, current);
}
