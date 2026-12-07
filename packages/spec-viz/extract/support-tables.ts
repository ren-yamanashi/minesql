import { existsSync, readdirSync, readFileSync, statSync } from "node:fs";
import { join } from "node:path";

/** Whether MineSQL has a feature of MySQL: all of it, none of it, or some of the rows below it. */
export type SupportMark = "○" | "×" | "一部";

/** A line of the specification: its file (as written, `docs/specification/<path>`) and its line, from 1. */
export interface SupportSource {
  file: string;
  line: number;
}

/** A feature with its one line of description and the line of the specification it is taken from. */
export interface SupportItem {
  name: string;
  description: string;
  source: SupportSource;
}

/** A row of a table of support: a feature with its mark, and the rows of the level below it. */
export interface SupportRow extends SupportItem {
  mark: SupportMark;
  rows: SupportRow[];
}

/** The table of support of a directory of the specification, with the features no mark tells (`others`). */
export interface SupportTable {
  /** The directory of the specification the file is named after (`003_dispatcher`, `errors`). */
  directory: string;
  rows: SupportRow[];
  others: SupportItem[];
}

/** The heading of the table's rows, and of the features no mark tells. */
export const tableHeading = "対応表";
export const othersHeading = "○/× で表せないもの";

const specPrefix = "docs/specification/";
const maxLevels = 3;

/**
 * The tables of support of the files of `dir` (`<directory>.md`), in the order of their names, each source checked
 * against the specification at `specRoot`. Throws, listing every error of every file: a line of a wrong form, a source
 * that is not a line of the specification, and a mark that does not match the marks of the rows below it.
 */
export function readSupportTables(dir: string, specRoot: string): SupportTable[] {
  const counts = new Map<string, number | undefined>();
  const lineCount = (file: string): number | undefined => {
    if (!counts.has(file)) {
      const path = file.startsWith(specPrefix) ? join(specRoot, file.slice(specPrefix.length)) : undefined;
      const found = path !== undefined && existsSync(path) && statSync(path).isFile();
      counts.set(file, found ? readFileSync(path, "utf8").replace(/\n$/, "").split("\n").length : undefined);
    }
    return counts.get(file);
  };
  const files = readdirSync(dir)
    .filter((file) => file.endsWith(".md"))
    .sort((a, b) => a.localeCompare(b));
  const errors: string[] = [];
  const tables = files.map((file) => {
    const read = parseSupport(readFileSync(join(dir, file), "utf8"), file.slice(0, -".md".length), lineCount);
    errors.push(...read.errors.map((error) => `support/${file}:${error}`));
    return read.table;
  });
  if (errors.length > 0) throw new Error(`the tables of support do not match their form:\n${errors.join("\n")}`);
  return tables;
}

/**
 * The table of support a file writes, and its errors, each `<line>: <what is wrong>`. `lineCount` gives the number of
 * lines of a file of the specification, undefined when there is no such file.
 */
export function parseSupport(
  markdown: string,
  directory: string,
  lineCount: (file: string) => number | undefined,
): { table: SupportTable; errors: string[] } {
  const errors: string[] = [];
  const rows: SupportRow[] = [];
  const others: SupportItem[] = [];
  const lines = new Map<SupportRow, number>();
  // The rows the next row may be put under: the last row of each level above it.
  const open: SupportRow[] = [];
  let section: string | undefined;
  markdown.split("\n").forEach((text, index) => {
    const at = index + 1;
    const fail = (what: string) => errors.push(`${at}: ${what}`);
    if (text.trim() === "") return;
    if (text.startsWith("# ") && section === undefined) return;
    if (text.startsWith("## ")) {
      section = text.slice(3).trim();
      if (section !== tableHeading && section !== othersHeading) fail(`unknown section ${section}`);
      return;
    }
    const item = /^( *)- (.*)$/.exec(text);
    if (!item || section === undefined) return fail("not an item of a list of a section");
    const [, indent = "", body = ""] = item;
    const read = readItem(body, section === tableHeading);
    if (typeof read === "string") return fail(read);
    const sourceError = checkSource(read.source, lineCount);
    if (sourceError) fail(sourceError);
    if (section === othersHeading) {
      if (indent !== "") return fail("an item of the features no mark tells has no level below it");
      others.push(read);
      return;
    }
    if (indent.length % 2 !== 0) return fail("an item is indented by two spaces for each level");
    const level = indent.length / 2;
    if (level >= maxLevels) return fail(`a row of level ${level + 1}: a table has ${maxLevels} levels at most`);
    if (level > open.length) return fail("a row is more than one level below the row above it");
    const row: SupportRow = { ...read, mark: read.mark ?? "○", rows: [] };
    lines.set(row, at);
    (level === 0 ? rows : (open[level - 1]?.rows ?? rows)).push(row);
    open.splice(level, open.length, row);
  });
  if (rows.length === 0) errors.push(`1: no row under ## ${tableHeading}`);
  errors.push(...markErrors(rows, lines));
  return { table: { directory, rows, others }, errors: errors.sort(byLine) };
}

const byLine = (a: string, b: string) => Number.parseInt(a, 10) - Number.parseInt(b, 10);

/**
 * The item a line writes after `- `: `[<mark> ]<name>: <description> (出どころ: <file>:<line>)`, the mark only where
 * `marked`; the error as text when the line is not of this form.
 */
function readItem(body: string, marked: boolean): (SupportItem & { mark?: SupportMark }) | string {
  const mark = /^(○|×|一部) /.exec(body)?.[1] as SupportMark | undefined;
  if (marked && mark === undefined) return "a row has no mark (○, × or 一部)";
  const rest = mark === undefined ? body : body.slice(mark.length + 1);
  const source = /^(.*) \(出どころ: ([^\s()]+):(\d+)\)$/.exec(rest);
  if (!source) return "an item has no source (出どころ: <file>:<line>) at its end";
  const [, words = "", file = "", line = ""] = source;
  const colon = nameEnd(words);
  if (colon === -1) return "an item has no description after its name and `: `";
  return {
    name: words.slice(0, colon),
    description: words.slice(colon + 2),
    source: { file, line: Number.parseInt(line, 10) },
    ...(mark === undefined ? {} : { mark }),
  };
}

/** Where the name ends: the first `: ` outside a code span; -1 when there is none. */
function nameEnd(words: string): number {
  let code = false;
  for (let index = 0; index < words.length; index += 1) {
    if (words[index] === "`") code = !code;
    else if (!code && words.startsWith(": ", index)) return index;
  }
  return -1;
}

function checkSource(source: SupportSource, lineCount: (file: string) => number | undefined): string | undefined {
  const count = lineCount(source.file);
  if (count === undefined) return `the source ${source.file} is not a file of the specification`;
  if (source.line < 1 || source.line > count) {
    return `the source ${source.file}:${source.line} is past the end of the file (${count} lines)`;
  }
  return undefined;
}

/** The mark a row with rows below it should have: ○ when they are all ○, × when they are all ×, and else 一部. */
export function expectedMark(rows: SupportRow[]): SupportMark {
  if (rows.every((row) => row.mark === "○")) return "○";
  return rows.every((row) => row.mark === "×") ? "×" : "一部";
}

function markErrors(rows: SupportRow[], lines: Map<SupportRow, number>): string[] {
  return rows.flatMap((row) => [
    ...markError(row, lines.get(row) ?? 0),
    ...markErrors(row.rows, lines),
  ]);
}

function markError(row: SupportRow, at: number): string[] {
  if (row.rows.length === 0) return row.mark === "一部" ? [`${at}: 一部 is the mark of a row with rows below it`] : [];
  const expected = expectedMark(row.rows);
  return row.mark === expected ? [] : [`${at}: the mark ${row.mark} does not match the rows below it (${expected})`];
}
