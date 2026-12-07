import { isRecord, text, textList } from "../c4/yaml-values.ts";
import { count, flags, list, only, texts } from "./yaml-readers.ts";

/** What a unit of a band is; a cell is as wide as its size in units, and the same size is as wide in every band. */
export const bandUnits = ["byte", "bit", "char", "page", "fraction", "item"] as const;
export type BandUnit = (typeof bandUnits)[number];

/**
 * A cell of a band as a model writes it: its name, its size in units (a number) or a text for a size that is not
 * one (`可変`), the kind it is of, whether it is drawn pale or with a dashed edge, whether it repeats (a loop arrow),
 * the unit it starts at when it does not start where the cell before it ends, and its description (Markdown).
 */
export interface BandCellSource {
  name: string;
  size: number | string;
  kind?: string;
  pale?: boolean;
  dashed?: boolean;
  repeat?: boolean;
  at?: number;
  text?: string;
}

/**
 * A band: its cells written out, or the fields of a byte table of the module's documents (`table`, its id). `name` is
 * shown above it, `result` on its right, and `chain` joins each cell to the next with an arrow.
 */
export interface BandRowSource {
  name?: string;
  table?: string;
  cells?: BandCellSource[];
  chain?: boolean;
  result?: string;
}

/**
 * A mark over (`above`) or under (`below`) a run of cells of a band: a bracket, a filled bar (`fill`), or the label
 * alone (`label`). The run goes from the cell `from` to the cell `to` (the same cell when left out), or between two
 * positions in units (`at`) on the band `row`.
 */
export interface BandBracketSource {
  from?: string;
  to?: string;
  row?: string;
  at?: [number, number];
  side: "above" | "below";
  style: "bracket" | "fill" | "label";
  label: string;
}

/** A line from a cell to a cell: of the band below or above, or an arc to a cell of the same band. */
export interface BandLinkSource {
  from: string;
  to: string;
}

/**
 * Values of the cells from `cells[0]` to the last of `cells`, taken from the specification: the `code`-th code span
 * (from 1) of the one item of the model's sections that starts with `item`, cut at each `split` (into characters when
 * left out), one value for each unit (each cell for fractions).
 */
export interface BandValueSource {
  cells: string[];
  item: string;
  code: number;
  split?: string;
}

/**
 * What an example puts on the bands: values, the cells it lights, more brackets and links, and its result. An example
 * with bands of its own (`rows`, when its cells differ from another example's) is drawn with them in place of the
 * model's, and with its own brackets and links only.
 */
export interface BandExampleSource {
  name?: string;
  rows?: BandRowSource[];
  values: BandValueSource[];
  lit: string[];
  brackets: BandBracketSource[];
  links: BandLinkSource[];
  result?: string;
}

/**
 * A diagram of bands of cells (`models/<module>/<file>.md` with one yaml block under `band:`). `rows` may be empty when
 * every example has bands of its own.
 */
export interface BandModel {
  unit: BandUnit;
  /** The units of a line: the bands go on in the next line after it. All the units on one line when left out. */
  perRow?: number;
  /** Writes the position in units at each edge of the cells. */
  edges: boolean;
  rows: BandRowSource[];
  /** The kinds of cells, in the order of their colors, keyed by the word the cells name them with. */
  kinds: { key: string; name: string; mark?: string }[];
  brackets: BandBracketSource[];
  links: BandLinkSource[];
  examples: BandExampleSource[];
  /** The first words of the items of the model's sections shown above the bands. */
  above: string[];
}

function cell(value: unknown, where: string): BandCellSource {
  const entry = only(value, ["name", "size", "kind", "pale", "dashed", "repeat", "at", "text"], where);
  const size = entry["size"] ?? 1;
  return {
    name: text(entry["name"], `${where} name`),
    size: typeof size === "string" ? size : count(size, `${where} size`),
    ...texts(entry, ["kind", "text"], where),
    ...flags(entry, ["pale", "dashed", "repeat"], where),
    ...(entry["at"] === undefined ? {} : { at: count(entry["at"], `${where} at`) }),
  };
}

function row(value: unknown, where: string): BandRowSource {
  const entry = only(value, ["name", "table", "cells", "chain", "result"], where);
  if ((entry["table"] === undefined) === (entry["cells"] === undefined)) {
    throw new Error(`${where}: give either table or cells`);
  }
  const cells = list(entry["cells"], `${where} cells`, cell);
  if (entry["cells"] !== undefined && cells.length === 0) throw new Error(`${where} cells: an empty list`);
  return {
    ...texts(entry, ["name", "table", "result"], where),
    ...(entry["cells"] === undefined ? {} : { cells }),
    ...flags(entry, ["chain"], where),
  };
}

function bracket(value: unknown, where: string): BandBracketSource {
  const entry = only(value, ["from", "to", "row", "at", "side", "style", "label"], where);
  const at = entry["at"];
  if ((entry["from"] === undefined) === (at === undefined)) throw new Error(`${where}: give either from or at`);
  if (at !== undefined && (!Array.isArray(at) || at.length !== 2)) throw new Error(`${where} at: not two positions`);
  if (at !== undefined && entry["row"] === undefined) throw new Error(`${where}: at needs the row`);
  const side = entry["side"] ?? "above";
  const style = entry["style"] ?? "bracket";
  if (side !== "above" && side !== "below") throw new Error(`${where} side: not above or below`);
  if (style !== "bracket" && style !== "fill" && style !== "label") {
    throw new Error(`${where} style: not bracket, fill or label`);
  }
  const positions = at as unknown[] | undefined;
  return {
    ...texts(entry, ["from", "to", "row"], where),
    ...(positions ? { at: [count(positions[0], `${where} at`), count(positions[1], `${where} at`)] } : {}),
    side,
    style,
    label: text(entry["label"], `${where} label`),
  };
}

function link(value: unknown, where: string): BandLinkSource {
  const entry = only(value, ["from", "to"], where);
  return { from: text(entry["from"], `${where} from`), to: text(entry["to"], `${where} to`) };
}

function values(value: unknown, where: string): BandValueSource {
  const entry = only(value, ["cells", "item", "code", "split"], where);
  const cells = textList(entry["cells"], `${where} cells`);
  if (cells.length === 0) throw new Error(`${where} cells: an empty list`);
  const code = entry["code"] ?? 1;
  if (typeof code !== "number" || !Number.isInteger(code) || code < 1) throw new Error(`${where} code: not 1 or more`);
  return {
    cells,
    item: text(entry["item"], `${where} item`),
    code,
    ...texts(entry, ["split"], where),
  };
}

function example(value: unknown, where: string): BandExampleSource {
  const entry = only(value, ["name", "rows", "values", "lit", "brackets", "links", "result"], where);
  const rows = list(entry["rows"], `${where} rows`, row);
  if (entry["rows"] !== undefined && rows.length === 0) throw new Error(`${where} rows: no band`);
  return {
    ...texts(entry, ["name", "result"], where),
    ...(entry["rows"] === undefined ? {} : { rows }),
    values: list(entry["values"], `${where} values`, values),
    lit: entry["lit"] === undefined ? [] : textList(entry["lit"], `${where} lit`),
    brackets: list(entry["brackets"], `${where} brackets`, bracket),
    links: list(entry["links"], `${where} links`, link),
  };
}

/** Reads the YAML of a band diagram (the value of `band:`); `where` names it in the errors. */
export function parseBandModel(value: unknown, where: string): BandModel {
  const keys = ["unit", "perRow", "edges", "rows", "kinds", "brackets", "links", "examples", "above"];
  const entry = only(value, keys, where);
  const unit = entry["unit"];
  if (!bandUnits.includes(unit as BandUnit)) throw new Error(`${where} unit: not one of ${bandUnits.join(", ")}`);
  const perRow = entry["perRow"];
  if (perRow !== undefined && (typeof perRow !== "number" || !Number.isInteger(perRow) || perRow < 1)) {
    throw new Error(`${where} perRow: not 1 or more`);
  }
  const rows = list(entry["rows"], `${where} rows`, row);
  const kinds = entry["kinds"] ?? {};
  if (!isRecord(kinds)) throw new Error(`${where} kinds: not a mapping`);
  const read = list(entry["examples"], `${where} examples`, example);
  const examples = read.length > 0 ? read : [{ values: [], lit: [], brackets: [], links: [] }];
  if (examples.some((one) => (one.rows ?? rows).length === 0)) throw new Error(`${where} rows: an example has no band`);
  if (read.length > 1 && read.some((one) => one.name === undefined)) {
    throw new Error(`${where} examples: more than one, each needs a name`);
  }
  return {
    unit: unit as BandUnit,
    ...(perRow === undefined ? {} : { perRow }),
    edges: flags(entry, ["edges"], where).edges ?? false,
    rows,
    kinds: Object.entries(kinds).map(([key, kind]) => {
      const own = only(kind, ["name", "mark"], `${where} kinds ${key}`);
      return {
        key,
        name: text(own["name"], `${where} kinds ${key} name`),
        ...texts(own, ["mark"], `${where} kinds ${key}`),
      };
    }),
    brackets: list(entry["brackets"], `${where} brackets`, bracket),
    links: list(entry["links"], `${where} links`, link),
    examples,
    above: entry["above"] === undefined ? [] : textList(entry["above"], `${where} above`),
  };
}
