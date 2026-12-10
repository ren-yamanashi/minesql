import type { BandLinkSource, BandModel, BandRowSource, BandUnit, BandValueSource } from "../extract/band-model.ts";
import type { ByteTable } from "../extract/byte-tables.ts";
import type { CoverageSection } from "../extract/coverage-sections.ts";
import { sectionParts } from "../extract/section-parts.ts";
import { oneStarting } from "../extract/first-words.ts";
import {
  type BandFrame,
  bandFrame,
  type CellRef,
  cellKey,
  type PageBandBracket,
  type PageBandRow,
  pageBracket,
} from "./band-cells.ts";
import type { PageNote } from "./flows.ts";
import { noteTree } from "./note-tree.ts";

/** A line from a cell to a cell of the band next to its band, or an arc between two cells of one band. */
export interface PageBandLink {
  from: CellRef;
  to: CellRef;
}

/**
 * What an example puts on the bands: the values of cells (keyed by cellKey, one for each unit), the cells it lights,
 * more brackets and links, and its result. An example with `rows` of its own is drawn with them in place of the
 * band's, and with its own brackets and links only.
 */
export interface PageBandExample {
  name?: string;
  rows?: PageBandRow[];
  values: Record<string, string[]>;
  lit: CellRef[];
  brackets: PageBandBracket[];
  links: PageBandLink[];
  result?: string;
}

/** A diagram of bands of cells of models/ as the page draws it (see extract/band-model.ts). */
export interface PageBand {
  /** The model's file (`acl/auth-string-example.md`). */
  id: string;
  title: string;
  /** Orders the page's drawings as the documents write them. */
  at: number;
  unit: BandUnit;
  perRow?: number;
  edges: boolean;
  rows: PageBandRow[];
  kinds: { name: string; mark?: string }[];
  brackets: PageBandBracket[];
  links: PageBandLink[];
  /** One at least; the reader chooses one when there are more. */
  examples: PageBandExample[];
  /** Items of the model's sections shown above the bands. */
  above: PageNote[];
}

const codeSpans = (markdown: string) => [...markdown.matchAll(/`([^`]+)`/g)].map((match) => match[1] ?? "");

/** The one part whose text is `words`, or else the one that starts with them (see first-words.ts). */
function partOf<T extends { text: string }>(parts: T[], words: string): T | undefined {
  return oneStarting(parts, words, (part) => part.text);
}

/**
 * The bands of a model drawn from `sections` (the model's `from`), `at` the line of its first section. Lists why they
 * cannot be drawn: a byte table, a kind, a cell or a band the model names that is not there, values that do not
 * fill their cells unit for unit or whose item or code span is not there, a link between bands not next to each other,
 * words of `above` that name no one item, and a code span of the model's words that is in no code span of the sections.
 */
export function pageBand(
  id: string,
  band: BandModel,
  title: string,
  sections: CoverageSection[],
  tables: ByteTable[],
  meanings: Record<string, Record<string, string>>,
  at: number,
): { band: PageBand } | { errors: string[] } {
  const errors: string[] = [];
  const kinds = band.kinds.map((kind) => kind.key);
  const written = sections.map((section) =>
    sectionParts(section).filter((part) => part.kind === "item" || part.kind === "paragraph"),
  );
  const parts = written.flat();
  const found =
    <T>(where: string) =>
    (read: T | string): T[] => {
      if (typeof read !== "string") return [read];
      errors.push(`${where}${read}`);
      return [];
    };
  const framed = (sources: BandRowSource[], where: string) => {
    const frame = bandFrame(sources, kinds, tables, meanings);
    errors.push(...frame.errors.map((error) => `${where}${error}`));
    const names = sources.map((row) => row.name ?? "");
    const marks = (list: BandModel["brackets"]) =>
      list.flatMap((bracket) => found<PageBandBracket>(where)(pageBracket(bracket, frame.find, names)));
    const joined = (list: BandLinkSource[]) => [...chains(sources, frame), ...links(list, frame, found(where))];
    return { frame, marks, joined };
  };
  const base = framed(band.rows, "");
  const examples = band.examples.map((example, index): PageBandExample => {
    const own = example.rows ? framed(example.rows, `examples ${index} `) : undefined;
    const { frame, marks } = own ?? base;
    const take = found<[string, string[]][]>(`examples ${index} `);
    return {
      ...(example.name === undefined ? {} : { name: example.name }),
      ...(own ? { rows: own.frame.rows } : {}),
      values: Object.fromEntries(
        example.values.flatMap((source) => take(cellValues(source, band.unit, frame, parts))).flat(),
      ),
      lit: example.lit.flatMap((reference) => found<CellRef>(`examples ${index} `)(frame.find(reference))),
      brackets: marks(example.brackets),
      links: own ? own.joined(example.links) : links(example.links, frame, found(`examples ${index} `)),
      ...(example.result === undefined ? {} : { result: example.result }),
    };
  });
  const above = band.above.map((words) => {
    const part = partOf(parts, words);
    if (!part) errors.push(`above: no one item starts with ${words}`);
    return part;
  });
  const brackets = base.marks(band.brackets);
  const joined = base.joined(band.links);
  errors.push(...codeErrors(band, title, parts));
  if (errors.length > 0) return { errors };
  return {
    band: {
      id,
      title,
      at,
      unit: band.unit,
      ...(band.perRow === undefined ? {} : { perRow: band.perRow }),
      edges: band.edges,
      rows: base.frame.rows,
      kinds: band.kinds.map(({ name, mark }) => ({ name, ...(mark === undefined ? {} : { mark }) })),
      brackets,
      links: joined,
      examples,
      above: noteTree(
        above.flatMap((part) => part ?? []),
        written,
      ),
    },
  };
}

/** The arcs from each cell of a band that chains its cells to the next cell. */
function chains(sources: BandRowSource[], frame: BandFrame): PageBandLink[] {
  return sources.flatMap((row, index) =>
    row.chain
      ? (frame.rows[index]?.cells.slice(1) ?? []).map((_, cell) => ({
          from: { row: index, cell },
          to: { row: index, cell: cell + 1 },
        }))
      : [],
  );
}

function links(list: BandLinkSource[], frame: BandFrame, found: (read: CellRef | string) => CellRef[]): PageBandLink[] {
  return list.flatMap((link) => {
    const [from] = found(frame.find(link.from));
    const [to] = found(frame.find(link.to));
    if (!from || !to) return [];
    if (Math.abs(from.row - to.row) <= 1) return [{ from, to }];
    found(`links: ${link.from} and ${link.to} are not in bands next to each other`);
    return [];
  });
}

/** The code spans of the model's words that are in no code span of the sections' items and paragraphs. */
function codeErrors(band: BandModel, title: string, parts: { text: string }[]): string[] {
  const spans = parts.flatMap((part) => codeSpans(part.text));
  const rows = [...band.rows, ...band.examples.flatMap((example) => example.rows ?? [])];
  const words = [
    title,
    ...rows.flatMap((row) => [row.name, row.result, ...(row.cells ?? []).flatMap((cell) => [cell.name, cell.text])]),
    ...band.kinds.flatMap((kind) => [kind.name, kind.mark]),
    ...[...band.brackets, ...band.examples.flatMap((example) => example.brackets)].map((bracket) => bracket.label),
    ...band.examples.flatMap((example) => [example.name, example.result]),
  ];
  // A span of the model is in a span of the sections when it stands there between non-word characters: `a` is in
  // `(a, b)`, but not in `2c`.
  const within = (span: string, spec: string) =>
    new RegExp(`(^|\\W)${span.replace(/[.*+?^${}()|[\]\\]/g, "\\$&")}($|\\W)`, "u").test(spec);
  return [...new Set(words.flatMap((word) => codeSpans(word ?? "")))]
    .filter((span) => !spans.some((spec) => within(span, spec)))
    .map((span) => `\`${span}\` is in no code span of the sections`);
}

/**
 * The values the source gives the run of cells, keyed by cell: the code span cut into one value for each unit of
 * each cell (each cell for fractions). A string saying why when they cannot be taken.
 */
function cellValues(
  source: BandValueSource,
  unit: BandUnit,
  frame: BandFrame,
  parts: { text: string }[],
): [string, string[]][] | string {
  const first = frame.find(source.cells[0] ?? "");
  const last = frame.find(source.cells.at(-1) ?? "");
  if (typeof first === "string") return `values: ${first}`;
  if (typeof last === "string") return `values: ${last}`;
  if (first.row !== last.row || first.cell > last.cell)
    return `values: ${source.cells.join(", ")} is not a run of one band`;
  const part = partOf(parts, source.item);
  if (!part) return `values: no one item starts with ${source.item}`;
  const code = codeSpans(part.text)[source.code - 1];
  if (code === undefined) return `values: ${source.item} has no code span ${source.code}`;
  const tokens = source.split === undefined ? [...code] : code.split(source.split);
  const cells = (frame.rows[first.row]?.cells ?? []).slice(first.cell, last.cell + 1);
  const sizes = cells.map((cell) => (unit === "fraction" ? 1 : cell.size));
  if (sizes.some((size) => size === undefined)) return `values: ${source.cells.join(", ")} has a cell without a size`;
  const units = sizes.reduce<number>((sum, size) => sum + (size ?? 0), 0);
  if (units !== tokens.length) return `values: ${tokens.length} values of ${source.item} for ${units} units`;
  let taken = 0;
  return cells.map((_, index) => {
    const size = sizes[index] ?? 0;
    const values = tokens.slice(taken, taken + size);
    taken += size;
    return [cellKey({ row: first.row, cell: first.cell + index }), values];
  });
}
