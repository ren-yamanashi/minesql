import { models, TABLESPACE } from "../../model/model";
import { href } from "../../route/route";
import { bandOf, byteRange, type Cell } from "../layouts/band";
import type { Field, Layout } from "../layouts/layout-model";
import type { Level, LevelCell } from "../layouts/levels";

type Quantity = { value: number };
type SizedLayout = Layout & { quantities?: Quantity[] };

const model = models[TABLESPACE] as unknown as {
  layouts: Record<string, SizedLayout>;
  rules: Record<string, { quantities?: Quantity[] }>;
};

const BYTE = 8;
export const PAGE_SIZE = 16384;
const BODY = "本体";
const FSP_HEADER = "FSP ヘッダー";

/** The pages whose body this module lays out, by their name in the address. */
export const pageKinds = {
  first: { name: "先頭のページ", layout: "descriptor-page" },
  inode: { name: "inode ページ", layout: "inode-page" },
  dictionary: { name: "ディクショナリヘッダーのページ", layout: "dictionary-header" },
} as const;

export type PageKind = keyof typeof pageKinds;

/** The layout inside a field, by the layout that has the field. The links of the model name the layouts and not the fields. */
export const insides: Record<string, Record<string, string>> = {
  page: { ヘッダー: "page-header", トレーラー: "page-trailer" },
  "descriptor-page": { [FSP_HEADER]: "fsp-header", "extent 記述子の配列": "extent-descriptor" },
  "fsp-header": {
    フラグ: "fsp-flags",
    "FREE リスト": "base-node",
    "FREE_FRAG リスト": "base-node",
    "FULL_FRAG リスト": "base-node",
    "満杯の inode ページのリスト": "base-node",
    "空きのある inode ページのリスト": "base-node",
  },
  "base-node": { 先頭のアドレス: "address", 末尾のアドレス: "address" },
  "list-node": { 前のアドレス: "address", 次のアドレス: "address" },
  "extent-descriptor": { "リストの node": "list-node", ビットマップ: "extent-bitmap" },
  "inode-page": { "inode ページのリストの node": "list-node", "inode の配列": "inode" },
  inode: { "FREE リスト": "base-node", "NOT_FULL リスト": "base-node", "FULL リスト": "base-node" },
  "dictionary-header": { "segment header": "segment-header" },
};

/** How many of the layout inside it an array holds, by the name of the array. */
const counts: Record<string, number | undefined> = {
  "extent 記述子の配列": model.layouts["descriptor-page"].quantities?.[0].value,
  "inode の配列": model.rules["inodes-per-page"].quantities?.[0].value,
};

const sizeOf = (id: string): number | undefined => model.layouts[id].quantities?.[0].value;

/** The FSP header stands before the array of the first page, and the model gives its fields alone. */
function fspHeader(): Field {
  const { fields } = model.layouts["fsp-header"];
  const first = Number(fields[0].at);
  const last = fields[fields.length - 1];
  return { name: FSP_HEADER, at: first, size: Number(last.at) + Number(last.size) - first, unit: "byte" };
}

function fieldsOf(id: string): Field[] {
  const fields = model.layouts[id].fields.map((field) => {
    const inside = insides[id]?.[field.name];
    return field.size !== undefined || inside === undefined || field.name in counts
      ? field
      : { ...field, size: sizeOf(inside) };
  });
  return id === "descriptor-page" ? [fspHeader(), ...fields] : fields;
}

/** Fills in what follows from the size of the page and from the count of an array. */
function filled(id: string, cell: Cell): Cell {
  const inside = insides[id]?.[cell.name];
  const count = counts[cell.name];
  const each = inside === undefined ? undefined : sizeOf(inside);
  if (count !== undefined && each !== undefined) {
    return { ...cell, kind: "fixed", bits: count * each * BYTE, size: `${each} バイト × ${count} 個` };
  }
  if (id !== "page") return cell;
  const trailer = Number(model.layouts.page.fields.find(({ name }) => name === "トレーラー")?.size);
  const end = PAGE_SIZE - trailer;
  if (cell.name === "トレーラー") return { ...cell, start: end * BYTE };
  if (cell.name !== BODY || cell.start === undefined) return cell;
  const bytes = end - cell.start / BYTE;
  return { ...cell, kind: "fixed", bits: bytes * BYTE, size: `${bytes} バイト` };
}

function whereOf(cell: Cell, base: string, isBits: boolean): string {
  if (!isBits) return byteRange(cell) ?? cell.position.replace(`${base}から`, "");
  if (cell.start === undefined || cell.bits === undefined) return cell.position;
  const last = cell.start + cell.bits - 1;
  return last === cell.start ? `${last}` : `${cell.start} 〜 ${last}`;
}

export type Place = { page?: string; open?: string; field?: string };

const linkTo = (kind: PageKind, open: string[], field?: string): string =>
  href("tablespace-layouts", {
    page: kind === "first" ? undefined : kind,
    open: open.length === 0 ? undefined : open.join("/"),
    field,
  });

const insideOf = (id: string, field: string, kind: PageKind): string | undefined =>
  id === "page" && field === BODY ? pageKinds[kind].layout : insides[id]?.[field];

function levelAt(id: string, path: string[], next: string | undefined, kind: PageKind, field?: string): Level {
  const layout = model.layouts[id];
  const isBits = layout.fields.every(({ unit }) => unit === "bit");
  const fields = fieldsOf(id);
  const cells = bandOf({ ...layout, fields }).cells.map((plain): LevelCell => {
    // A field in bits has its position in bits too
    const start = isBits && plain.start !== undefined ? plain.start / BYTE : plain.start;
    const cell = filled(id, { ...plain, start });
    const inside = insideOf(id, cell.name, kind);
    const isOpen = inside !== undefined && cell.name === next;
    const target = inside === undefined || isOpen ? path : [...path, cell.name];
    return {
      ...cell,
      // Two fields of the dictionary header have one name
      field: fields.find(({ name, at }) => name === cell.name && (typeof at !== "number" || at * BYTE === plain.start)),
      where: whereOf(cell, layout.base, isBits),
      inside: inside === undefined ? undefined : isOpen ? "open" : "closed",
      href: linkTo(kind, target, inside === undefined ? cell.name : undefined),
      isSelected: next === undefined && cell.name === field,
    };
  });
  const isBody = path.length === 1 && path[0] === BODY;
  return {
    id: path.join("/"),
    title: isBody ? `${pageKinds[kind].name}の本体` : layout.name,
    base: layout.base,
    cells,
    choices: isBody
      ? (Object.keys(pageKinds) as PageKind[]).map((one) => ({
          name: pageKinds[one].name,
          href: linkTo(one, path),
          isCurrent: one === kind,
        }))
      : [],
    inAddressOrder: true,
    notes: layout.given === undefined ? [] : [`i は、${layout.given}`],
    ...(isBits ? { unit: "bit" } : {}),
  };
}

/** The bands from the page down to the last field that the place opens. */
export function levelsOf({ page, open, field }: Place): Level[] {
  const kind = page !== undefined && Object.hasOwn(pageKinds, page) ? (page as PageKind) : "first";
  const ids = ["page"];
  const path: string[] = [];
  for (const name of open?.split("/") ?? []) {
    const inside = insideOf(ids[ids.length - 1], name, kind);
    if (inside === undefined) break;
    ids.push(inside);
    path.push(name);
  }
  return ids.map((id, depth) => levelAt(id, path.slice(0, depth), path[depth], kind, field));
}
