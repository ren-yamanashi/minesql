import { createContext } from "react";

/** Moves to the page at `path` and opens its table `tableId` there. */
export type OpenOnPage = (path: string, tableId: string) => void;

/** How a field opens a table of another page; none where the reader cannot be moved to another page. */
export const OpenOnPageContext = createContext<OpenOnPage | undefined>(undefined);

/**
 * The bands drawn among the page's drawings by their tables' ids, which a field of one of them opens; none where the
 * bands are not drawn among the page's drawings.
 */
export const PageBandsContext = createContext<Map<string, HTMLElement> | undefined>(undefined);

let requested: string | undefined;

/** Asks the byte tables of the page moved to next to open the table `tableId`. */
export function requestTable(tableId: string): void {
  requested = tableId;
}

/**
 * The table asked for by requestTable, once, when `has` says the caller draws it: the request is then forgotten, and
 * kept for another caller otherwise.
 */
export function takeRequestedTable(has: (tableId: string) => boolean = () => true): string | undefined {
  const tableId = requested;
  if (tableId === undefined || !has(tableId)) return undefined;
  requested = undefined;
  return tableId;
}
