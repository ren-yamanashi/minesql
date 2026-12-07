import type { TableTexts } from "../c4/texts.ts";
import type { ByteTable, UnreadTable } from "../extract/byte-tables.ts";
import type { TableGroup } from "../extract/module-tables.ts";

/** A field of a byte table as the page draws it. */
export interface LayoutField {
  name: string;
  offset?: string;
  size: string;
  /** The size in bytes when the table gives it as a number; the size of a field without one is a text (`可変`). */
  bytes?: number;
  meaning: string;
  /** The table the field opens. */
  opens?: string;
  /** The path of the page that has the table the field opens, when it is not the field's page (see withTablePages). */
  opensPage?: string;
}

export interface LayoutTable {
  id: string;
  title: string;
  fields: LayoutField[];
}

/** The byte tables of a page, or of a part of the storage engine (`part`). */
export interface LayoutGroup {
  part?: string;
  tables: LayoutTable[];
}

/** Why the page's byte tables that cannot be drawn are not drawn, as the reading of the specification says. */
export function generatedUndrawn(groups: TableGroup[]): Record<string, string> {
  return Object.fromEntries(groups.flatMap((group) => group.unread).map((table) => [table.id, table.reason]));
}

/** The texts of the page's byte tables as the specification gives them, keyed by the table's id. */
export function generatedTableTexts(groups: TableGroup[]): Record<string, TableTexts> {
  return Object.fromEntries(
    groups
      .flatMap((group) => group.tables)
      .map((table) => [
        table.id,
        { title: table.title, fields: Object.fromEntries(table.fields.map((field) => [field.name, field.meaning])) },
      ]),
  );
}

/**
 * The page's byte tables with the page's texts, without the groups that have no table to draw. A field opens the
 * table right below it when its meaning says `下の表`, the table of the page named the same as the field, or the table
 * its texts say, which may be of another page (see withTablePages). Throws, listing every mismatch, when the texts lack
 * a table or a field of the specification or have one it does not have; and when a table that cannot be drawn is not
 * in `undrawn`, or a table in `undrawn` can be drawn or is not in the specification.
 */
export function pageLayouts(
  groups: TableGroup[],
  texts: Record<string, TableTexts> | undefined,
  where: string,
  undrawn: Record<string, string> = {},
): LayoutGroup[] {
  const tables = groups.flatMap((group) => group.tables);
  const errors = [
    ...layoutErrors(tables, texts ?? {}, where),
    ...undrawnErrors(
      tables,
      groups.flatMap((group) => group.unread),
      undrawn,
      where,
    ),
  ];
  if (errors.length > 0) throw new Error(`the texts do not match the specification:\n${errors.join("\n")}`);
  return groups
    .filter((group) => group.tables.length > 0)
    .map((group) => ({
      ...(group.part === undefined ? {} : { part: group.part }),
      tables: group.tables.map((table) => {
        const text = texts?.[table.id];
        return {
          id: table.id,
          title: text?.title ?? table.title,
          fields: table.fields.map((field) => {
            const opens = text?.opens?.[field.name] ?? opened(table, field.name, field.meaning, tables);
            const bytes = /^\d+$/.test(field.size) ? Number(field.size) : undefined;
            return {
              name: field.name,
              ...(field.offset === undefined ? {} : { offset: field.offset }),
              size: field.size,
              ...(bytes === undefined ? {} : { bytes }),
              meaning: text?.fields[field.name] ?? "",
              ...(opens === undefined ? {} : { opens }),
            };
          }),
        };
      }),
    }));
}

function opened(table: ByteTable, name: string, meaning: string, tables: ByteTable[]): string | undefined {
  if (meaning.includes("下の表") && tables.some((candidate) => candidate.id === table.below)) return table.below;
  const named = tables.filter((candidate) => candidate !== table && candidate.title === name);
  return named.length === 1 ? named[0]?.id : undefined;
}

/**
 * The pages with each field that opens a table of another page given that page's path (`opensPage`). Throws, listing
 * every one, when a field opens a table that no page has.
 */
export function withTablePages<T extends { path: string; layouts?: LayoutGroup[] }>(pages: T[]): T[] {
  const tablesOf = (page: T) => (page.layouts ?? []).flatMap((group) => group.tables);
  const pageOf = new Map(pages.flatMap((page) => tablesOf(page).map((table) => [table.id, page.path] as const)));
  const errors: string[] = [];
  const linked = pages.map((page) => {
    if (!page.layouts) return page;
    const own = new Set(tablesOf(page).map((table) => table.id));
    const link = (table: LayoutTable, field: LayoutField): LayoutField => {
      if (field.opens === undefined || own.has(field.opens)) return field;
      const path = pageOf.get(field.opens);
      if (path === undefined)
        errors.push(`${page.path} ${table.id}: ${field.name} opens ${field.opens}, which no page has`);
      return path === undefined ? field : { ...field, opensPage: path };
    };
    const layouts = page.layouts.map((group) => ({
      ...group,
      tables: group.tables.map((table) => ({ ...table, fields: table.fields.map((field) => link(table, field)) })),
    }));
    return { ...page, layouts };
  });
  if (errors.length > 0) throw new Error(`the byte tables open tables that no page has:\n${errors.join("\n")}`);
  return linked;
}

function layoutErrors(tables: ByteTable[], texts: Record<string, TableTexts>, where: string): string[] {
  const ids = tables.map((table) => table.id);
  return [
    ...Object.keys(texts)
      .filter((id) => !ids.includes(id))
      .map((id) => `${where} layouts: ${id} is not in the specification`),
    ...tables.flatMap((table) => {
      const text = texts[table.id];
      if (!text) return [`${where} layouts: no texts for ${table.id}`];
      const names = table.fields.map((field) => field.name);
      return [
        ...names.filter((name) => !(name in text.fields)).map((name) => `${where} ${table.id}: no text for ${name}`),
        ...Object.keys(text.fields)
          .filter((name) => !names.includes(name))
          .map((name) => `${where} ${table.id}: ${name} is not in the specification`),
        ...Object.keys(text.opens ?? {})
          .filter((name) => !names.includes(name))
          .map((name) => `${where} ${table.id}: opens ${name}, which is not in the specification`),
      ];
    }),
  ];
}

function undrawnErrors(
  tables: ByteTable[],
  unread: UnreadTable[],
  undrawn: Record<string, string>,
  where: string,
): string[] {
  const listed = Object.keys(undrawn);
  return [
    ...unread
      .filter((table) => !listed.includes(table.id))
      .map((table) => `${where} undrawn: ${table.id} cannot be drawn (${table.reason}), but is not listed`),
    ...listed.flatMap((id) => {
      if (tables.some((table) => table.id === id)) return [`${where} undrawn: ${id} can be drawn, remove it`];
      if (unread.some((table) => table.id === id)) return [];
      return [`${where} undrawn: ${id} is not in the specification`];
    }),
  ];
}
