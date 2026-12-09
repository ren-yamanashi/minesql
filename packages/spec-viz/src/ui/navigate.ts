import { createContext } from "react";

/** Moves to the page at a path; none where the reader cannot be moved to another page. */
export const NavigateContext = createContext<((path: string) => void) | undefined>(undefined);
