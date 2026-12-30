import { href, type Params } from "../../route/route";
import { bandOf, byteRange, type Cell, onBytes, partsOf } from "./band";
import { commonLayouts } from "./common-layouts";
import { type Field, type Layout, layoutModel } from "./layout-model";
import { acrossBase, holdingsOf } from "./nesting";
import { startOfPosition } from "./position";
import { insideOf, nameOf, nestings, ROW_VERSION } from "./view";

export type LevelCell = Cell & {
  field?: Field;
  /** The position in as few words as the model allows, for the table. */
  where: string;
  /** Opens the inside, or closes it when it is open. */
  href: string;
  /** Whether the field has an inside, and whether that is the next level. */
  inside?: "closed" | "open";
  isSelected: boolean;
};

/** One band of the figure. Every level but the first is the inside of a cell of the one above it. */
export type Level = {
  id: string;
  title: string;
  /** What the positions count from. */
  base: string;
  /** Set when the positions count bits and not bytes. */
  unit?: "bit";
  cells: LevelCell[];
  /** How many cells stand before the base, when the band goes on both sides of it. */
  origin?: number;
  /** The other layouts that can stand after the base. */
  choices: { name: string; href: string; isCurrent: boolean }[];
  inAddressOrder: boolean;
  /** What holds for all of its positions and values. */
  notes: string[];
};

export type Place = { layout?: string; within?: string; field?: string };

/** The field that holds the records. The model says that a node has records, but not in which field. */
export const RECORD_FIELD = "レコードの領域";

const holdings = holdingsOf(layoutModel, nestings);
const held = holdings.map(({ child }) => child);
const nested = nestings.map(({ child }) => child);
const root = Object.keys(layoutModel.layouts).find((id) => !held.includes(id) && !nested.includes(id)) ?? "";

/** A record is drawn as one band: what is before its origin, then the columns of one kind of index. */
const beforeOrigin = held.find((id) => layoutModel.layouts[id].direction === "backward") ?? "";
const recordKinds = acrossBase(layoutModel, beforeOrigin, nestings);

const CLUSTERED = "clustered-record";

const rootFields = layoutModel.layouts[root].fields;
const fieldWithParts = (name: string | undefined): Field | undefined =>
  rootFields.find((field) => field.name === name && field.parts !== undefined);

const layoutOf = (id: string): Pick<Layout, "name" | "base" | "direction" | "given" | "byteOrder" | "fields"> =>
  commonLayouts[id] ?? layoutModel.layouts[id];

const linkTo = ({ layout, within, field }: Place): string =>
  href("layouts", { layout: layout === root ? undefined : layout, within, field } satisfies Params);

function whereOf(cell: Cell, base: string, field: Field | undefined): string {
  const range = byteRange(cell);
  // The table says once, over the column, what the positions count from
  if (range === undefined || cell.bits === 0) return cell.position.replace(`${base}から`, "");
  if (onBytes(cell)) return range;
  const bits = typeof field?.at === "object" ? field.at.bits : undefined;
  return bits === undefined ? cell.position : `${range} の${bits} ビット`;
}

/** The parts of a field from where the field itself starts, since the model gives them lengths alone. */
function partsFrom(field: Field): Cell[] {
  let start = startOfPosition(field.at);
  return partsOf(field).map((cell) => {
    const placed = { ...cell, start };
    start = start === undefined || cell.bits === undefined ? undefined : start + cell.bits;
    return placed;
  });
}

const BYTE_ORDERS = { big: "ビッグエンディアン", little: "リトルエンディアン" };

const notesOf = ({ given, byteOrder }: Pick<Layout, "given" | "byteOrder">): string[] => [
  ...(given === undefined ? [] : [given]),
  ...(byteOrder === undefined ? [] : [`2 バイト以上の値は${BYTE_ORDERS[byteOrder]}`]),
];

type Band = Omit<Level, "cells"> & { cells: { cell: Cell; host: string; field?: Field; part?: string }[] };

const cellsOf = (id: string): Band["cells"] => {
  const layout = layoutOf(id);
  return bandOf(layout).cells.map((cell) => ({
    cell,
    host: id,
    field: layout.fields.find(({ name }) => name === cell.name),
  }));
};

function bandAt(id: string): Band {
  const parts = fieldWithParts(id);
  if (parts !== undefined) {
    const cells = partsFrom(parts).map((cell) => ({ cell, host: root, part: cell.name }));
    return { id, title: id, base: layoutModel.layouts[root].base, cells, choices: [], inAddressOrder: true, notes: [] };
  }
  const { name, base } = layoutOf(id);
  if (!recordKinds.includes(id)) {
    const { inAddressOrder } = bandOf(layoutOf(id));
    return { id, title: name, base, cells: cellsOf(id), choices: [], inAddressOrder, notes: notesOf(layoutOf(id)) };
  }
  const before = cellsOf(beforeOrigin).filter(({ cell }) => id === CLUSTERED || cell.name !== ROW_VERSION);
  return {
    id,
    title: "レコード",
    base,
    cells: [...before, ...cellsOf(id)],
    origin: before.length,
    choices: recordKinds.map((kind) => ({
      name: nameOf(kind).replace(/のレコード$/, ""),
      href: linkTo({ layout: kind }),
      isCurrent: kind === id,
    })),
    inAddressOrder: true,
    notes: notesOf(layoutOf(id)),
  };
}

/** The bands from the page down to the one the place names. */
function trailOf({ layout, within }: Place): string[] {
  if (layout === undefined || layout === root) return [root];
  if (layout === beforeOrigin) return [root, recordKinds[0]];
  if (recordKinds.includes(layout) || Object.hasOwn(commonLayouts, layout) || fieldWithParts(layout) !== undefined) {
    return [root, layout];
  }
  if (!nested.includes(layout)) return [root];
  if (nestings.some(({ host, child, part }) => host === root && child === layout && part === undefined)) {
    return [root, layout];
  }
  const known =
    within !== undefined &&
    (recordKinds.includes(within) || fieldWithParts(within) !== undefined) &&
    bandAt(within).cells.some((cell) => insideOfCell(within, cell) === layout);
  return [root, known ? within : recordKinds[0], layout];
}

/** What a cell of the band opens. */
function insideOfCell(band: string, { cell, host, part }: Band["cells"][number]): string | undefined {
  if (host === root && part === undefined) {
    if (cell.name === RECORD_FIELD) return recordKinds[0];
    if (Object.hasOwn(commonLayouts, cell.name) || fieldWithParts(cell.name) !== undefined) return cell.name;
  }
  return insideOf(host, part === undefined ? cell.name : band).find((nesting) => nesting.part === part)?.child;
}

export function levelsOf(place: Place): Level[] {
  const trail = trailOf(place);
  return trail.map((id, depth) => {
    const band = bandAt(id);
    const next = trail[depth + 1];
    const within = depth === 0 ? undefined : id;
    // The band of the next level can be another kind of record than the one the cell opens first
    const isNext = (inside: string): boolean =>
      next !== undefined && (inside === next || [inside, next].every((one) => recordKinds.includes(one)));
    const cells = band.cells.map((one): LevelCell => {
      const { cell, field } = one;
      const inside = insideOfCell(id, one);
      const isOpen = inside !== undefined && isNext(inside);
      const self = { layout: id };
      return {
        ...cell,
        size: cell.kind === "unstated" ? "カラムの長さ" : cell.size,
        field,
        where: whereOf(cell, band.base, field),
        inside: inside === undefined ? undefined : isOpen ? "open" : "closed",
        href: linkTo(isOpen ? self : inside === undefined ? { ...self, field: cell.name } : { layout: inside, within }),
        isSelected: next === undefined && cell.name === place.field,
      };
    });
    return { ...band, cells };
  });
}
