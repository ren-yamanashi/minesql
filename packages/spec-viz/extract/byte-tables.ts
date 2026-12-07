import type { Parent, RootContent, Table, TableCell } from "mdast";
import { inlineMarkdown, parseMarkdown } from "./markdown.ts";

/** A row of a byte table: a field, where it starts (when the table has offsets), its size and what it holds. */
export interface ByteField {
  name: string;
  offset?: string;
  size: string;
  /** Markdown. */
  meaning: string;
}

/** A table of the specification with the columns 欄 / (オフセット) / 大きさ / 意味 (or 内容). */
export interface ByteTable {
  /** `<document>#<n>`: the n-th such table of the document (relative to docs/specification). */
  id: string;
  /** The name the text right before the table gives it (see tableTitle). */
  title: string;
  fields: ByteField[];
  /** The table right after it in the document, when that is a byte table (a field meaning `下の表の欄` points at it). */
  below?: string;
}

/** A table with the columns of a byte table that cannot be drawn, and why. */
export interface UnreadTable {
  id: string;
  title: string;
  reason: string;
}

const integer = (text: string | undefined) =>
  text !== undefined && /^[−-]?\d+$/.test(text) ? Number(text.replace("−", "-")) : undefined;

/** The byte tables of a document, in its order, and the ones with their columns that cannot be read. */
export function documentTables(markdown: string, document: string): { tables: ByteTable[]; unread: UnreadTable[] } {
  const found = tablesWithText(parseMarkdown(markdown));
  const tables: ByteTable[] = [];
  const unread: UnreadTable[] = [];
  let count = 0;
  found.forEach(({ table, before }, index) => {
    const [header = [], ...rows] = table.children.map((row) => row.children.map(cellText));
    if (!isByteHeader(header)) return;
    count += 1;
    const id = `${document}#${count}`;
    const title = tableTitle(before);
    const read = readFields(header, rows);
    if (typeof read === "string") {
      unread.push({ id, title, reason: read });
      return;
    }
    const next = found[index + 1];
    const below = isByteHeader(next?.table.children[0]?.children.map(cellText) ?? []);
    tables.push({ id, title, fields: read, ...(below ? { below: `${document}#${count + 1}` } : {}) });
  });
  return { tables, unread };
}

/** The id `documentTables` gives each table of the tree that has the columns of a byte table. */
export function byteTableIds(root: Parent, document: string): Map<Table, string> {
  const tables = tablesWithText(root)
    .map(({ table }) => table)
    .filter((table) => isByteHeader(table.children[0]?.children.map(cellText) ?? []));
  return new Map(tables.map((table, index) => [table, `${document}#${index + 1}`]));
}

/** Whether a table's header is that of a byte table: 欄 first, then a column of sizes. */
export function isByteHeader(header: string[]): boolean {
  return header[0] === "欄" && header.some((cell) => cell.startsWith("大きさ"));
}

/**
 * The fields of the rows; a string saying why when the columns or the offsets do not read as a byte table. A field may
 * be in the table twice only when `repeatable`: the texts of the page name the fields of the specification's tables.
 */
export function readFields(header: string[], rows: string[][], repeatable = false): ByteField[] | string {
  const withOffset = header[1] === "オフセット";
  const columns = withOffset ? 4 : 3;
  const last = header[columns - 1];
  if (header.length !== columns || !header[columns - 2]?.startsWith("大きさ") || (last !== "意味" && last !== "内容")) {
    return `the columns are ${header.join(" / ")}`;
  }
  const fields = rows.map(([name = "", ...rest]) => {
    const [offset, size = "", meaning = ""] = withOffset ? rest : [undefined, ...rest];
    return { name, ...(offset === undefined ? {} : { offset }), size, meaning };
  });
  const names = fields.map((field) => field.name);
  const repeated = names.find((name, index) => names.indexOf(name) !== index);
  if (repeated !== undefined && !repeatable) return `the field ${repeated} is in the table twice`;
  for (const [index, field] of fields.entries()) {
    const next = integer(fields[index + 1]?.offset);
    const [offset, size] = [integer(field.offset), integer(field.size)];
    if (offset === undefined || size === undefined || next === undefined || offset + size === next) continue;
    return `${field.name} at ${offset} of ${size} bytes does not end where ${fields[index + 1]?.name} starts (${next})`;
  }
  return fields;
}

/**
 * The name of the table from the text before it: the subject of `<name>の欄は次のとおり`, `<name>は…、欄は次のとおり`,
 * `<name>は次のとおり` or `<name>は、…次の欄を持つ`; otherwise the whole text. A note in parentheses at the end is
 * dropped.
 */
export function tableTitle(text: string): string {
  const plain = text.replace(/\s*\([^()]*\)$/, "").trim();
  const patterns = [
    /^(.+?)の欄は次のとおり/,
    /^(.+?)は[^、]*、欄は次のとおり/,
    /^(.+?)は次のとおり/,
    /^(.+?)は、.*次の欄を持つ/,
  ];
  for (const pattern of patterns) {
    const subject = pattern.exec(plain)?.[1];
    if (subject) return subject.trim();
  }
  return plain;
}

/** The text of a cell of a table, as Markdown. */
export function cellText(cell: TableCell): string {
  return inlineMarkdown(cell.children).trim();
}

/** Every table of the tree, in the document's order, with the text of the paragraph right before it. */
function tablesWithText(root: Parent): { table: Table; before: string }[] {
  return root.children.flatMap((node, index) => {
    if (node.type === "table") {
      const previous: RootContent | undefined = root.children[index - 1];
      return [{ table: node, before: previous?.type === "paragraph" ? inlineMarkdown(previous.children) : "" }];
    }
    return "children" in node ? tablesWithText(node) : [];
  });
}
