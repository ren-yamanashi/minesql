/** The color scheme the site is shown in. */
export type Scheme = "light" | "dark";

/** The key of localStorage that keeps the scheme the reader chose. */
export const schemeKey = "minesql-spec:scheme";

// localStorage throws when the browser does not let the page use it (storage turned off, some private windows): the
// site is then shown in the OS's scheme, and a choice lasts until the page is left.

/** The scheme the reader chose, kept in the storage; undefined when none is kept or the storage cannot be read. */
export function storedScheme(storage: () => Pick<Storage, "getItem">): Scheme | undefined {
  try {
    const value = storage().getItem(schemeKey);
    return value === "light" || value === "dark" ? value : undefined;
  } catch {
    return undefined;
  }
}

/** Keeps the scheme the reader chose in the storage; does nothing when the storage cannot be written. */
export function storeScheme(storage: () => Pick<Storage, "setItem">, scheme: Scheme): void {
  try {
    storage().setItem(schemeKey, scheme);
  } catch {
    // The choice still applies to the page shown.
  }
}

/** The scheme to show: the one the reader chose, or else the OS's. */
export function shownScheme(chosen: Scheme | undefined, osDark: boolean): Scheme {
  return chosen ?? (osDark ? "dark" : "light");
}

/** The scheme the button switches to from `scheme`. */
export function otherScheme(scheme: Scheme): Scheme {
  return scheme === "dark" ? "light" : "dark";
}
