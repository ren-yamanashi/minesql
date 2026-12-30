// Checks the tables under coverage/ (docs/verification.md, "Coverage of the model by the pages").
// The table of a module has a row for every item of its model: the pages that show the item, or the reason none does.
// A module needs its table from its first page that a row can name.
// With `names <module>`, lists the pages whose code writes the ID of each item instead.
import { execFileSync } from "node:child_process";
import { existsSync, readdirSync, readFileSync } from "node:fs";
import { dirname, join, relative } from "node:path";
import { fileURLToPath } from "node:url";

/** The keys of a model that hold no item a page shows: what the module is, the references, and the lines left out. */
const NOT_ITEMS = ["module", "references", "excluded"];

export type Model = Record<string, Record<string, unknown>>;
export type Rows = Record<string, unknown>;

/** The items of the model that need a row, each as "rules.search-mode". */
export const itemsOf = (model: Model): string[] =>
  Object.entries(model)
    .filter(([collection]) => !NOT_ITEMS.includes(collection))
    .flatMap(([collection, items]) => Object.keys(items).map((id) => `${collection}.${id}`));

const isText = (value: unknown): boolean => typeof value === "string" && value.trim() !== "";

function rowProblem(row: unknown, pages: string[]): string | undefined {
  if (typeof row !== "object" || row === null) return "has no pages and no reason";
  const { pages: shownOn, reason, ...others } = row as { pages?: unknown; reason?: unknown };
  if (Object.keys(others).length > 0) return `has the unknown field ${Object.keys(others)[0]}`;
  if ((shownOn === undefined) === (reason === undefined)) return "needs either pages or a reason, and not both";
  if (reason !== undefined) return isText(reason) ? undefined : "has an empty reason";
  if (!Array.isArray(shownOn) || shownOn.length === 0) return "names no page";
  const unknown = shownOn.find((page) => !pages.includes(page));
  return unknown === undefined ? undefined : `names ${String(unknown)}, which is not a page that a row can name`;
}

/** What the table of a module lacks, has too much of, or states in a wrong form. */
export function problemsOf(items: string[], rows: Rows, pages: string[]): string[] {
  const missing = items.filter((item) => !Object.hasOwn(rows, item)).map((item) => `${item} has no row`);
  const stale = Object.keys(rows)
    .filter((item) => !items.includes(item))
    .map((item) => `${item} has a row, but the model has no such item`);
  const wrong = Object.entries(rows).flatMap(([item, row]) => {
    const problem = rowProblem(row, pages);
    return problem === undefined ? [] : [`${item} ${problem}`];
  });
  return [...missing, ...stale, ...wrong];
}

/** Whether the module is checked: it has a page that a row can name, or it has a table already. */
export const needsCheck = (pages: string[], hasTable: boolean): boolean => pages.length > 0 || hasTable;

/**
 * The pages whose code writes the ID of the item.
 * A hint only: a page can show an item without writing its ID, and the same word can be the ID of another item.
 */
export function pagesNaming(item: string, codeOf: Record<string, string>): string[] {
  const id = item.slice(item.indexOf(".") + 1).replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
  const written = new RegExp(`["'\`]${id}["'\`]`);
  return Object.keys(codeOf).filter((page) => written.test(codeOf[page]));
}

const here = dirname(fileURLToPath(import.meta.url));
const generated = join(here, "../src/.generated");
const pagesDir = join(here, "../src/pages");
const tables = join(here, "../coverage");

const readJson = (file: string) => JSON.parse(readFileSync(file, "utf8"));

/**
 * The pages that list every item of a collection without choosing among them.
 * A row names none of them, since a row with one would say nothing about the item.
 */
const LISTING_PAGES = ["layouts", "model", "rules", "tablespace-layouts", "terms"];

/** The module that the meta of a page names by a constant of src/model/model.ts, like `module: BTREE`. */
export function moduleOf(page: string): string | undefined {
  const constant = /\bmodule: (\w+)/.exec(readFileSync(join(pagesDir, page, "meta.ts"), "utf8"))?.[1];
  if (constant === undefined) return undefined;
  const declared = new RegExp(`export const ${constant} = "([^"]+)"`);
  return declared.exec(readFileSync(join(here, "../src/model/model.ts"), "utf8"))?.[1];
}

/** The code that the site runs, without the tests, of each page of the module that a row can name. */
function readPages(module: string): Record<string, string> {
  const isCode = (file: string) => /\.tsx?$/.test(file) && !/\.test\.|(^|\/)testing\//.test(file);
  const pages = readdirSync(pagesDir).filter((page) => !LISTING_PAGES.includes(page) && moduleOf(page) === module);
  return Object.fromEntries(
    pages.map((page) => {
      const files = readdirSync(join(pagesDir, page), { recursive: true, encoding: "utf8" });
      const code = files.filter(isCode).map((file) => readFileSync(join(pagesDir, page, file), "utf8"));
      return [page, code.join("\n")];
    }),
  );
}

/** The modules that have a model, as "011_storage/004_btree". */
export const readModules = (): string[] =>
  readdirSync(generated, { recursive: true, encoding: "utf8" })
    .filter((file) => file.endsWith(".json") && file.includes("/"))
    .map((file) => file.replace(/\.json$/, ""))
    .sort();

function check(): number {
  let failed = 0;
  // A page of one module can show an item of another, as that of the checkpoint shows the rules of the page cleaner
  const nameable = readModules().flatMap((module) => Object.keys(readPages(module)));
  for (const module of readModules()) {
    const codeOf = readPages(module);
    const table = join(tables, `${module}.json`);
    if (!needsCheck(Object.keys(codeOf), existsSync(table))) {
      console.log(`${module}: no page that a row can name yet, so no table`);
      continue;
    }
    const items = itemsOf(readJson(join(generated, `${module}.json`)));
    const rows: Rows = existsSync(table) ? readJson(table) : {};
    const problems = problemsOf(items, rows, nameable);
    const named = items.filter((item) => pagesNaming(item, codeOf).length > 0).length;
    console.log(`${module}: ${items.length} items, ${named} with an ID that the code of a page writes`);
    for (const problem of problems) console.error(`${relative(join(here, ".."), table)}: ${problem}`);
    failed += problems.length;
  }
  return failed;
}

function listNames(module: string): void {
  // git does not keep src/.generated, so a new worktree has no model to read
  execFileSync(process.execPath, [join(here, "export-model.ts")], { stdio: ["ignore", "ignore", "inherit"] });
  const codeOf = readPages(module);
  for (const item of itemsOf(readJson(join(generated, `${module}.json`)))) {
    console.log(`${item}\t${pagesNaming(item, codeOf).join(" ")}`);
  }
}

if (import.meta.main) {
  const [command, module] = process.argv.slice(2);
  if (command === "names") listNames(module);
  else process.exitCode = check() > 0 ? 1 : 0;
}
