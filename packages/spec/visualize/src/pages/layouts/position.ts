import type { Direction, Position } from "./layout-model";

const BYTE = 8;

/** Reads a range of bits (e.g. "上位 4") inside a value of the given number of bits. */
export function bitRange(range: string, total: number): { start: number; bits: number } | undefined {
  if (range === "最上位") return { start: 0, bits: 1 };
  if (range === "最下位") return { start: total - 1, bits: 1 };
  const matched = /^(上位|下位)\s*(\d+)$/.exec(range);
  if (matched === null) return undefined;
  const bits = Number(matched[2]);
  return { start: matched[1] === "上位" ? 0 : total - bits, bits };
}

/** The first bit of a field counted from the base, when the position alone tells it. */
export function startOfPosition(at: Position): number | undefined {
  if (typeof at === "number") return at * BYTE;
  if (typeof at === "string") return undefined;
  const offsets = at.offsets ?? (at.offset === undefined ? [] : [at.offset]);
  if (offsets.length === 0) return undefined;
  const start = Math.min(...offsets) * BYTE;
  if (at.bits === undefined) return start;
  const range = bitRange(at.bits, offsets.length * BYTE);
  return range === undefined ? undefined : start + range.start;
}

export const signed = (value: number): string => (value < 0 ? `−${-value}` : `${value}`);

const fromBase = (base: string, offset: number): string =>
  offset < 0 ? `${base} − ${-offset}` : `${base} + ${offset}`;

/** The position of a field in words, for every way the model writes a position. */
export function positionText(at: Position, base: string, direction: Direction): string {
  if (typeof at === "string") return at;
  if (typeof at === "number") return fromBase(base, at);
  const offsets = at.offsets ?? (at.offset === undefined ? [] : [at.offset]);
  if (offsets.length > 0) {
    const bytes = offsets.map((offset) => fromBase(base, offset)).join(" と ");
    return at.bits === undefined ? bytes : `${bytes} の${at.bits} ビット`;
  }
  if (at.order !== undefined) {
    return `${base}から${direction === "backward" ? "先頭方向へ" : "後ろへ"} ${at.order} 番目`;
  }
  const after = at.after === undefined ? "" : `「${at.after}」の直後`;
  const before = at.before === undefined ? "" : `「${at.before}」の直前`;
  if (after !== "" && before !== "") return `${after}から${before}まで`;
  return after + before;
}
