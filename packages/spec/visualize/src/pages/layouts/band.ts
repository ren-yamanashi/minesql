import type { Direction, Field, Layout, Part, Unit } from "./layout-model";
import { bitRange, positionText, signed, startOfPosition } from "./position";

const BYTE = 8;

/** How the model writes the length of a field. "unstated" is a field with no length in the model. */
export type LengthKind = "fixed" | "variable" | "empty" | "unstated";

export type Cell = {
  name: string;
  kind: LengthKind;
  /** The length in bits, when the model writes it as a number. */
  bits?: number;
  /** The first bit counted from the base, when it can be calculated. */
  start?: number;
  size: string;
  position: string;
  when?: string;
  grows?: Direction;
  value?: string;
};

export type Band = {
  cells: Cell[];
  /** False when the model writes a position as a sentence, so that the order of the cells is only the order of the model. */
  inAddressOrder: boolean;
  base: string;
  direction: Direction;
};

const unitText = (unit: Unit): string => (unit === "byte" ? "バイト" : "ビット");

function lengthOf(size: number | string | undefined, unit: Unit): Pick<Cell, "kind" | "bits" | "size"> {
  if (size === undefined) return { kind: "unstated", size: "長さの記載なし" };
  if (typeof size === "string") {
    return { kind: "variable", size: /\d/.test(size) ? `${size} ${unitText(unit)}` : size };
  }
  const bits = unit === "byte" ? size * BYTE : size;
  return { kind: size === 0 ? "empty" : "fixed", bits, size: `${size} ${unitText(unit)}` };
}

const orderOf = (field: Field): number | undefined => (typeof field.at === "object" ? field.at.order : undefined);

/** Adds up the lengths from the base. Stops at a field whose length is unknown or that is there only on a condition. */
function startsByOrder(fields: Field[], direction: Direction): Map<Field, number> {
  const starts = new Map<Field, number>();
  const sorted = [...fields].sort((a, b) => (orderOf(a) ?? 0) - (orderOf(b) ?? 0));
  let edge = 0;
  for (const field of sorted) {
    const { bits } = lengthOf(field.size, field.unit);
    if (direction === "forward") starts.set(field, edge);
    if (bits === undefined) break;
    edge += direction === "forward" ? bits : -bits;
    if (direction === "backward") starts.set(field, edge);
    if (field.when !== undefined) break;
  }
  return starts;
}

function sortByAddress(fields: Field[], starts: Map<Field, number>, direction: Direction): Field[] {
  if (fields.every((field) => orderOf(field) !== undefined)) {
    const sign = direction === "forward" ? 1 : -1;
    return [...fields].sort((a, b) => sign * ((orderOf(a) ?? 0) - (orderOf(b) ?? 0)));
  }
  if (fields.every((field) => starts.has(field))) {
    return [...fields].sort((a, b) => (starts.get(a) ?? 0) - (starts.get(b) ?? 0));
  }
  return fields;
}

export function bandOf(layout: Pick<Layout, "base" | "direction" | "fields">): Band {
  const direction = layout.direction ?? "forward";
  const ordered = layout.fields.every((field) => orderOf(field) !== undefined);
  const starts = ordered ? startsByOrder(layout.fields, direction) : new Map<Field, number>();
  for (const field of layout.fields) {
    const start = startOfPosition(field.at);
    if (start !== undefined) starts.set(field, start);
  }
  const cells = sortByAddress(layout.fields, starts, direction).map((field) => ({
    name: field.name,
    ...lengthOf(field.size, field.unit),
    start: starts.get(field),
    position: positionText(field.at, layout.base, direction),
    when: field.when,
    grows: field.grows,
  }));
  const inWords = layout.fields.some((field) => typeof field.at === "string");
  return { cells, inAddressOrder: !inWords, base: layout.base, direction };
}

function partCell(part: Part, field: Field): Cell {
  const total = lengthOf(field.size, field.unit).bits;
  const range = part.bits === undefined || total === undefined ? undefined : bitRange(part.bits, total);
  const length = range === undefined ? lengthOf(part.size, part.unit ?? field.unit) : lengthOf(range.bits, "bit");
  return {
    name: part.name,
    ...length,
    start: range?.start,
    position: part.bits === undefined ? "" : `${part.bits}${/\d$/.test(part.bits) ? " " : ""}ビット`,
    value: part.value === undefined ? undefined : `${part.value}`,
  };
}

/** The parts inside one field, from the top bit when they are ranges of bits. */
export function partsOf(field: Field): Cell[] {
  const cells = (field.parts ?? []).map((part) => partCell(part, field));
  if (cells.every((cell) => cell.start !== undefined)) cells.sort((a, b) => (a.start ?? 0) - (b.start ?? 0));
  return cells;
}

/** Whether a cell covers whole bytes only, as far as the model tells. */
export function onBytes(cell: Cell): boolean {
  return (cell.start ?? 0) % BYTE === 0 && (cell.bits ?? 0) % BYTE === 0;
}

/** A position in bits as an offset in bytes, and the bits from there when it is not at the top of a byte. */
export function offsetText(bits: number): string {
  const byte = Math.floor(bits / BYTE);
  const bit = bits - byte * BYTE;
  return bit === 0 ? signed(byte) : `${signed(byte)} と ${bit} ビット`;
}

/** The first and the last byte a cell covers, when both can be calculated. */
export function byteRange(cell: Cell): string | undefined {
  if (cell.start === undefined) return undefined;
  const first = Math.floor(cell.start / BYTE);
  if (cell.bits === undefined) return `${signed(first)} から`;
  if (cell.bits === 0) return undefined;
  const last = Math.ceil((cell.start + cell.bits) / BYTE) - 1;
  return first === last ? signed(first) : `${signed(first)} 〜 ${signed(last)}`;
}
