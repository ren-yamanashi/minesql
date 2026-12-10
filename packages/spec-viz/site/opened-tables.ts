import type { PageFlowGroup } from "./flows.ts";
import type { LayoutField, LayoutGroup, LayoutTable } from "./layouts.ts";
import type { PageNode, PageSequence } from "./sequences.ts";

/** What a page draws byte tables with: its byte tables, and the groups of its flows (its main flow's among them). */
export interface TablePage {
  path: string;
  layouts?: LayoutGroup[];
  flows?: PageFlowGroup[];
  mainFlow?: { group: PageFlowGroup };
}

/** The byte tables of the page: those of its byte tables, then those drawn as bands among its diagrams. */
export function pageTables(page: Omit<TablePage, "path">): LayoutTable[] {
  const groups = [...(page.mainFlow ? [page.mainFlow.group] : []), ...(page.flows ?? [])];
  return [
    ...(page.layouts ?? []).flatMap((group) => group.tables),
    ...groups.flatMap((group) => (group.byteBands ?? []).map((band) => band.table)),
  ];
}

/** The byte tables of the page's own: those of its byte tables, then those of its bands marked its own. */
function ownTables(page: TablePage): LayoutTable[] {
  const groups = [...(page.mainFlow ? [page.mainFlow.group] : []), ...(page.flows ?? [])];
  return [
    ...(page.layouts ?? []).flatMap((group) => group.tables),
    ...groups.flatMap((group) => (group.byteBands ?? []).flatMap((band) => (band.own ? [band.table] : []))),
  ];
}

/**
 * The path of the page that opens each byte table of `pages` when another page opens it, by the table's id: the page
 * that has the table as its own (in its byte tables, or as a band marked its own), or else the first page that draws it
 * as a band.
 */
export function tableHomes(pages: TablePage[]): Map<string, string> {
  const homes = new Map(pages.flatMap((page) => ownTables(page).map((table) => [table.id, page.path] as const)));
  for (const page of pages) {
    for (const table of pageTables(page)) if (!homes.has(table.id)) homes.set(table.id, page.path);
  }
  return homes;
}

/**
 * The pages with each field of a byte table (of the byte tables, or drawn as a band) and each message of a sequence
 * diagram that opens a table of another page given that page's path (`opensPage`, see tableHomes). Throws, listing
 * every one, when a field or a message opens a table that no page has.
 */
export function withTablePages<T extends TablePage>(pages: T[]): T[] {
  const homes = tableHomes(pages);
  const errors: string[] = [];
  const linked = pages.map((page) => {
    const own = new Set(pageTables(page).map((table) => table.id));
    const pathOf = (opens: string, what: string) => {
      const path = homes.get(opens);
      if (path === undefined) errors.push(`${page.path} ${what} opens ${opens}, which no page has`);
      return path;
    };
    const field = (table: LayoutTable, one: LayoutField): LayoutField => {
      if (one.opens === undefined || own.has(one.opens)) return one;
      const path = pathOf(one.opens, `${table.id}: ${one.name}`);
      return path === undefined ? one : { ...one, opensPage: path };
    };
    const linkTable = (table: LayoutTable) => ({ ...table, fields: table.fields.map((one) => field(table, one)) });
    const node = (sequence: string, one: PageNode): PageNode => {
      if (one.kind === "block") {
        const branches = one.branches.map((branch) => ({
          ...branch,
          nodes: branch.nodes.map((n) => node(sequence, n)),
        }));
        return { ...one, branches };
      }
      if (one.kind === "note" || one.opens === undefined || own.has(one.opens)) return one;
      const path = pathOf(one.opens, `${sequence}: ${one.text}`);
      return path === undefined ? one : { ...one, opensPage: path };
    };
    const linkSequence = (sequence: PageSequence) => ({
      ...sequence,
      nodes: sequence.nodes.map((one) => node(sequence.id, one)),
    });
    const group = (found: PageFlowGroup): PageFlowGroup => ({
      ...found,
      ...(found.sequences ? { sequences: found.sequences.map(linkSequence) } : {}),
      ...(found.byteBands
        ? { byteBands: found.byteBands.map((band) => ({ ...band, table: linkTable(band.table) })) }
        : {}),
    });
    return {
      ...page,
      ...(page.layouts ? { layouts: page.layouts.map((one) => ({ ...one, tables: one.tables.map(linkTable) })) } : {}),
      ...(page.flows ? { flows: page.flows.map(group) } : {}),
      ...(page.mainFlow ? { mainFlow: { ...page.mainFlow, group: group(page.mainFlow.group) } } : {}),
    };
  });
  if (errors.length > 0) throw new Error(`the byte tables open tables that no page has:\n${errors.join("\n")}`);
  return linked;
}
