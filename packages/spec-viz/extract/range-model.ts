import { parse } from "yaml";
import { isRecord, text } from "../c4/yaml-values.ts";

/**
 * A span of a row, by whole numbers on the line: a range from `from` to `to`, drawn as a box with its name and text
 * when it has either and else as a bar, or a point `at` a place of the line.
 */
export type RangeSpan = { from: number; to: number; name?: string; text?: string } | { at: number };

/** A row of spans along the line, under its name; `apart` sets it apart from the rows above it. */
export interface RangeRow {
  name: string;
  apart: boolean;
  spans: RangeSpan[];
}

/** A bracket over the span named `over`, with words of the specification on it. */
export interface RangeBracket {
  over: string;
  label: string;
}

/** Rows of spans along one line from 0 to `length` (`axis` says what the line holds), and brackets over spans. */
export interface RangeModel {
  axis: string;
  length: number;
  rows: RangeRow[];
  brackets: RangeBracket[];
}

/**
 * Reads the YAML of a model of ranges (`ranges:` with `axis`, `length`, `rows` and `brackets`). Throws, listing every
 * mismatch: a key it does not know, a place that is not a whole number on the line, a range that ends before it starts,
 * two spans of a row that overlap, a name twice, the first row set apart, and a bracket over no range of that name.
 */
export function parseRangeModel(source: string, where: string): RangeModel {
  const document: unknown = parse(source);
  const value = record(isRecord(document) ? document["ranges"] : undefined, `${where} ranges`, [
    "axis",
    "length",
    "rows",
    "brackets",
  ]);
  const length = value["length"];
  if (typeof length !== "number" || !Number.isInteger(length) || length <= 0) {
    throw new Error(`${where} length: not a whole number above 0`);
  }
  const rows = list(value["rows"], `${where} rows`).map((entry, index) => row(entry, `${where} rows ${index}`));
  const brackets =
    value["brackets"] === undefined
      ? []
      : list(value["brackets"], `${where} brackets`).map((entry, index) =>
          bracket(entry, `${where} brackets ${index}`),
        );
  const ranges = rows.flatMap((found) => found.spans.flatMap((span) => ("from" in span ? [span] : [])));
  const named = ranges.flatMap((span) => (span.name === undefined ? [] : [span.name]));
  const errors = [
    ...rows.flatMap((found) => [
      ...found.spans.flatMap((span) => placeErrors(span, length)).map((error) => `${where} ${found.name}: ${error}`),
      ...overlaps(found.spans).map((pair) => `${where} ${found.name}: ${pair} overlap`),
    ]),
    ...twice(rows.map((found) => found.name)).map((name) => `${where} rows: ${name} is named twice`),
    ...twice(named).map((name) => `${where} spans: ${name} is named twice`),
    ...(rows[0]?.apart ? [`${where} rows: the first row cannot be set apart`] : []),
    ...brackets
      .filter((found) => !named.includes(found.over))
      .map((found) => `${where} brackets: ${found.over} is not the name of a range`),
  ];
  if (errors.length > 0) throw new Error(errors.join("\n"));
  return { axis: text(value["axis"], `${where} axis`), length, rows, brackets };
}

/** How the span is written in an error. */
export function spanLabel(span: RangeSpan): string {
  if ("at" in span) return `the point at ${span.at}`;
  return span.name ?? `the range from ${span.from} to ${span.to}`;
}

function row(value: unknown, where: string): RangeRow {
  const entry = record(value, where, ["name", "apart", "spans"]);
  const apart = entry["apart"] ?? false;
  if (typeof apart !== "boolean") throw new Error(`${where} apart: not true or false`);
  return {
    name: text(entry["name"], `${where} name`),
    apart,
    spans: list(entry["spans"], `${where} spans`).map((found, index) => span(found, `${where} spans ${index}`)),
  };
}

function span(value: unknown, where: string): RangeSpan {
  if (isRecord(value) && "at" in value) return { at: place(record(value, where, ["at"])["at"], `${where} at`) };
  const entry = record(value, where, ["from", "to", "name", "text"]);
  return {
    from: place(entry["from"], `${where} from`),
    to: place(entry["to"], `${where} to`),
    ...(entry["name"] === undefined ? {} : { name: text(entry["name"], `${where} name`) }),
    ...(entry["text"] === undefined ? {} : { text: text(entry["text"], `${where} text`) }),
  };
}

function bracket(value: unknown, where: string): RangeBracket {
  const entry = record(value, where, ["over", "label"]);
  return { over: text(entry["over"], `${where} over`), label: text(entry["label"], `${where} label`) };
}

function place(value: unknown, where: string): number {
  if (typeof value !== "number" || !Number.isInteger(value)) throw new Error(`${where}: not a whole number`);
  return value;
}

function placeErrors(span: RangeSpan, length: number): string[] {
  const on = (at: number) => at >= 0 && at <= length;
  if ("at" in span) return on(span.at) ? [] : [`${spanLabel(span)} is off the line (0 to ${length})`];
  return [
    ...(on(span.from) && on(span.to) ? [] : [`${spanLabel(span)} is off the line (0 to ${length})`]),
    ...(span.from < span.to ? [] : [`${spanLabel(span)} does not end after it starts`]),
  ];
}

/** The pairs of spans that would be drawn over each other: two ranges that share a stretch, a point inside a range, or two points at one place. */
function overlaps(spans: RangeSpan[]): string[] {
  const share = (a: RangeSpan, b: RangeSpan): boolean => {
    if ("at" in a && "at" in b) return a.at === b.at;
    if ("at" in a) return "from" in b && b.from < a.at && a.at < b.to;
    if ("at" in b) return share(b, a);
    return a.from < b.to && b.from < a.to;
  };
  return spans.flatMap((a, index) =>
    spans.slice(index + 1).flatMap((b) => (share(a, b) ? [`${spanLabel(a)} and ${spanLabel(b)}`] : [])),
  );
}

function record(value: unknown, where: string, keys: string[]): Record<string, unknown> {
  if (!isRecord(value)) throw new Error(`${where}: not a mapping`);
  const unknownKeys = Object.keys(value).filter((key) => !keys.includes(key));
  if (unknownKeys.length > 0) throw new Error(`${where}: unknown keys ${unknownKeys.join(", ")}`);
  return value;
}

function list(value: unknown, where: string): unknown[] {
  if (!Array.isArray(value) || value.length === 0) throw new Error(`${where}: not a list with an entry`);
  return value;
}

function twice(values: string[]): string[] {
  return [...new Set(values.filter((value, index) => values.indexOf(value) !== index))];
}
