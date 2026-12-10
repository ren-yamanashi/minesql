import type { ListItem, Table } from "mdast";
import type { CompareCellTexts, CompareTexts } from "../c4/texts-yaml-parts.ts";
import type { CoverageSection } from "../extract/coverage-sections.ts";
import { inlineMarkdown, itemText } from "../extract/markdown.ts";
import { partStarting } from "../extract/part-lines.ts";
import { sectionTables } from "./choices.ts";
import { shownTitle } from "./display-words.ts";
import type { MainFlow, PageFlowGroup, PageNote } from "./flows.ts";

/** What a cell of a row laid side by side holds: items of the section, a drawing of the page, or a table of the section. */
export type CompareCell =
  | {
      kind: "items";
      subtitle?: string;
      items: PageNote[];
      /** The items are nested in the item two cells before, written after the table between them. */
      nested?: true;
    }
  | { kind: "drawing"; id: string }
  | { kind: "table"; id: string; header: string[]; rows: string[][] };

/** A row of the two columns: the cells of each side start at the same height. */
export interface CompareRow {
  left: CompareCell[];
  right: CompareCell[];
}

/** A section laid in two columns side by side. */
export interface PageCompare {
  id: string;
  /** The section the columns lay out. */
  section: string;
  /** Orders the page's drawings as the documents write them: the line of the section's first item laid out. */
  at: number;
  columns: [string, string];
  rows: CompareRow[];
  /** The texts of the items the columns show (the titles of the columns included). */
  texts: string[];
}

const topItems = (section: CoverageSection): ListItem[] =>
  section.nodes.flatMap((node) => (node.type === "list" ? node.children : []));

/** The items of the lists among the nodes as notes, without those `omitted` names (and the items nested in those). */
function listNotes(nodes: ListItem["children"], omitted: Set<string>): PageNote[] {
  return nodes.flatMap((child) =>
    child.type === "list"
      ? child.children.flatMap((inner) => {
          const text = itemText(inner);
          return omitted.has(text) ? [] : [{ text, children: nested(inner, omitted) }];
        })
      : [],
  );
}

/** The items nested in the item as notes, without those `omitted` names (and the items nested in those). */
function nested(item: ListItem, omitted: Set<string>): PageNote[] {
  return listNotes(item.children, omitted);
}

/**
 * The items nested in the item that the item writes before the table and after it, as notes (see nested); undefined
 * when the table is not one of the item's own nodes.
 */
function aroundTable(
  item: ListItem,
  table: Table,
  omitted: Set<string>,
): { before: PageNote[]; after: PageNote[] } | undefined {
  const at = item.children.indexOf(table);
  if (at < 0) return undefined;
  return {
    before: listNotes(item.children.slice(0, at), omitted),
    after: listNotes(item.children.slice(at + 1), omitted),
  };
}

/**
 * The side of the column a title item heads, and its subtitle: the item as the page writes it (see shownTitle) is the
 * column's title (`MySQL の仕様` for `MySQL での仕様`), or the title with the subtitle in parentheses after it
 * (`MySQL の仕様 (証明書と秘密鍵)`).
 */
function columnOf(item: string, columns: [string, string]): { side: "left" | "right"; subtitle?: string } | undefined {
  const text = shownTitle(item);
  for (const [index, title] of columns.entries()) {
    const side = index === 0 ? "left" : "right";
    if (text === title) return { side };
    const subtitle = new RegExp(`^${title.replace(/[.*+?^${}()|[\]\\]/g, "\\$&")} \\(([^()]+)\\)$`).exec(text)?.[1];
    if (subtitle) return { side, subtitle };
  }
  return undefined;
}

const noteTexts = (notes: PageNote[]): string[] => notes.flatMap((note) => [note.text, ...noteTexts(note.children)]);

/**
 * The section's items laid in two columns: under its items that start with the titles of the columns (each such item
 * starts a row on its side, the right one going beside the left one right before it), or as the texts' `rows` say. An
 * item's cell right before the cell of a table the item holds shows the items nested in it written before the table, and
 * a cell of those written after it follows the table's. The items `omitted` names are left out with the items nested in
 * them, and so is a column's title whose items all are. Why it cannot be laid out: a cell naming an item, a drawing or a
 * table the section and the page do not have, or no items.
 */
export function pageCompare(
  section: CoverageSection,
  texts: CompareTexts,
  omitted: Set<string>,
  offset: number,
  drawings: Set<string>,
): PageCompare | { errors: string[] } {
  const errors: string[] = [];
  const rows: CompareRow[] = [];
  const lines: number[] = [];
  const titles: string[] = [];
  if (texts.rows === undefined) {
    // The row a right column goes beside: the one the left column right before it starts.
    let open: CompareRow | undefined;
    for (const item of topItems(section)) {
      const column = columnOf(itemText(item), texts.columns);
      const items = nested(item, omitted);
      if (!column) continue;
      if (omitted.has(itemText(item)) || items.length === 0) {
        open = undefined;
        continue;
      }
      lines.push(item.position?.start.line ?? 0);
      titles.push(itemText(item));
      const cell: CompareCell = { kind: "items", ...(column.subtitle ? { subtitle: column.subtitle } : {}), items };
      if (column.side === "right" && open) open.right.push(cell);
      else rows.push(column.side === "left" ? { left: [cell], right: [] } : { left: [], right: [cell] });
      open = column.side === "left" ? rows.at(-1) : undefined;
    }
  } else {
    const tableOf = (one: CompareCellTexts | undefined) =>
      one && "table" in one ? sectionTables(section).find((table) => table.id === one.table) : undefined;
    // An item's cell right before the cell of a table the item holds: the item's nested items split around the table.
    const around = (item: CompareCellTexts | undefined, table: CompareCellTexts | undefined) => {
      const holder = item && "item" in item ? partStarting(section, item.item)?.item : undefined;
      const held = tableOf(table)?.table;
      return holder && held ? aroundTable(holder, held, omitted) : undefined;
    };
    const cell = (texts: CompareCellTexts, before?: CompareCellTexts, after?: CompareCellTexts): CompareCell[] => {
      if ("drawing" in texts) {
        if (drawings.has(texts.drawing)) return [{ kind: "drawing", id: texts.drawing }];
        errors.push(`${texts.drawing} is not a drawing of the page`);
        return [];
      }
      if ("table" in texts) {
        const found = tableOf(texts);
        if (!found) errors.push(`${texts.table} is not a table of the section`);
        const [header = [], ...body] = (found?.table.children ?? []).map((row) =>
          row.children.map((one) => inlineMarkdown(one.children).trim()),
        );
        const rest = around(before, texts)?.after ?? [];
        const restCell: CompareCell[] = rest.length > 0 ? [{ kind: "items", items: rest, nested: true }] : [];
        return found ? [{ kind: "table", id: texts.table, header, rows: body }, ...restCell] : [];
      }
      const part = partStarting(section, texts.item);
      if (!part?.item) {
        errors.push(`no one item starts with ${texts.item}`);
        return [];
      }
      lines.push(part.line);
      const children = around(texts, after)?.before ?? nested(part.item, omitted);
      return [{ kind: "items", items: [{ text: part.text, children }] }];
    };
    const side = (cells: CompareCellTexts[]) =>
      cells.flatMap((one, index) => cell(one, cells[index - 1], cells[index + 1]));
    rows.push(...texts.rows.map((row) => ({ left: side(row.left), right: side(row.right) })));
  }
  if (rows.length === 0) errors.push("no items to lay out");
  if (errors.length > 0) return { errors };
  const shown = rows.flatMap((row) => [...row.left, ...row.right]);
  return {
    id: `${section.id} (compare)`,
    section: section.id,
    at: offset + (lines.length > 0 ? Math.min(...lines) : section.line),
    columns: texts.columns,
    rows,
    texts: [...titles, ...shown.flatMap((cell) => (cell.kind === "items" ? noteTexts(cell.items) : []))],
  };
}

/** The elements of the page's diagram the reader chooses one of, each with its section laid in two columns. */
export interface PageChooser {
  /** By the element's fqn, with its title as the diagram draws it on one line. */
  options: { element: string; title: string; compare: PageCompare }[];
}

/** The ids of the drawings the cells of the sections laid side by side hold, which are drawn in those cells only. */
export function heldDrawings(compares: PageCompare[]): string[] {
  return compares.flatMap((compare) =>
    compare.rows.flatMap((row) =>
      [...row.left, ...row.right].flatMap((cell) => (cell.kind === "drawing" ? [cell.id] : [])),
    ),
  );
}

/**
 * The ids of the drawings the cells of the page's sections laid side by side hold: those among its drawings and those
 * under its diagram when the reader chooses an element of it.
 */
export function pageHeldDrawings(page: {
  flows?: PageFlowGroup[];
  mainFlow?: MainFlow;
  chooser?: PageChooser;
}): string[] {
  const groups = [...(page.mainFlow ? [page.mainFlow.group] : []), ...(page.flows ?? [])];
  return heldDrawings([
    ...groups.flatMap((group) => group.compares ?? []),
    ...(page.chooser?.options ?? []).map((option) => option.compare),
  ]);
}
