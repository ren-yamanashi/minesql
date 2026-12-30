// Breaks the simulations one place at a time and lists the breaks that no test finds
// (docs/verification.md, "Breaking the code of the simulations").
//   node scripts/break-simulation.ts <commit> [page...]
// breaks the lines that changed since the commit, of the simulations of the pages (e.g. buffer-operate) or of every page.
import { execFileSync, spawn } from "node:child_process";
import { existsSync, globSync, readFileSync } from "node:fs";
import { dirname, join, relative } from "node:path";
import { parseSync } from "vite-plus";
import { type Break, breaksOf, changedLines } from "./breaks.ts";

const ROOT = join(import.meta.dirname, "..");
const PAGES = join(ROOT, "src/pages");

/** The files that the file loads, itself included. */
function loadedBy(file: string, loaded = new Set<string>()): Set<string> {
  if (loaded.has(file)) return loaded;
  loaded.add(file);
  for (const { moduleRequest, entries } of parseSync(file, readFileSync(file, "utf8")).module.staticImports) {
    if (entries.length > 0 && entries.every(({ isType }) => isType)) continue;
    const path = `${join(dirname(file), moduleRequest.value)}.ts`;
    if (moduleRequest.value.startsWith(".") && existsSync(path)) loadedBy(path, loaded);
  }
  return loaded;
}

/** The signals that end the script, after which nothing would stop an endless loop in the tests. */
const ENDS = ["SIGINT", "SIGTERM", "SIGHUP"] as const;

const pageOf = (file: string): string => relative(PAGES, file).split("/")[0];

/** The pages whose simulation loads each file. A file of a page with a simulation belongs to that page alone. */
function pagesOfFiles(): Map<string, string[]> {
  const pages = new Map<string, string[]>();
  for (const path of globSync(["*/simulate/run.ts", "*/node/node-run.ts"], { cwd: PAGES })) {
    const entry = join(PAGES, path);
    for (const file of loadedBy(entry)) pages.set(file, [...(pages.get(file) ?? []), pageOf(entry)]);
  }
  for (const [file, users] of pages) if (users.includes(pageOf(file))) pages.set(file, [pageOf(file)]);
  return pages;
}

/** The tests of the page, without the trees of every shape, which take minutes for each run. */
const testsOf = (page: string): string[] =>
  globSync(`src/pages/${page}/**/*.test.ts`, { cwd: ROOT }).filter((test) => !test.includes("every-tree"));

type Run = { hasPassed: boolean; seconds: number };

/** Runs the tests, with the file broken when there is one. A run past the limit counts as failed. */
function runTests(tests: string[], limit: number, target?: { file: string; one: Break }): Promise<Run> {
  const args = ["test", "run", "--config", "scripts/break-simulation.config.ts", "--maxWorkers=1", "--bail=1"];
  // An endless loop can fill the memory before it reaches the limit
  args.push("--execArgv=--max-old-space-size=2048", ...tests);
  const env = { ...process.env, BREAK: JSON.stringify(target ?? {}) };
  return new Promise((resolve, reject) => {
    const from = Date.now();
    let log = "";
    // The runner starts processes of its own, which only a signal to the group reaches
    const child = spawn("./node_modules/.bin/vp", args, { cwd: ROOT, env, detached: true });
    const stop = () => process.kill(-child.pid!, "SIGKILL");
    const interrupt = () => (stop(), process.exit(130));
    const timer = setTimeout(stop, limit);
    for (const signal of ENDS) process.once(signal, interrupt);
    child.stdout.on("data", (data) => (log += data));
    child.stderr.on("data", (data) => (log += data));
    child.on("error", reject);
    child.on("close", (status) => {
      clearTimeout(timer);
      for (const signal of ENDS) process.off(signal, interrupt);
      if (target !== undefined && !log.includes("BROKEN")) reject(new Error(`no test loads ${target.file}\n${log}`));
      if (target === undefined && status !== 0) reject(new Error(`the tests fail without a break\n${log}`));
      resolve({ hasPassed: status === 0, seconds: (Date.now() - from) / 1000 });
    });
  });
}

const flat = (code: string): string => code.replaceAll(/\s+/g, " ").trim().slice(0, 100);

const [commit, ...chosen] = process.argv.slice(2);
if (commit === undefined) throw new Error("usage: node scripts/break-simulation.ts <commit> [page...]");
const git = (...args: string[]): string =>
  execFileSync("git", args, { cwd: ROOT, encoding: "utf8", maxBuffer: Number.POSITIVE_INFINITY });
const pagesOf = pagesOfFiles();
const unknown = chosen.find((page) => ![...pagesOf.values()].flat().includes(page));
if (unknown !== undefined) throw new Error(`${unknown} is not a page with a simulation`);
const top = git("rev-parse", "--show-toplevel").trim();
const options = ["--unified=0", "--no-color", "--no-ext-diff", "--dst-prefix=b/"];
const diff = git("diff", ...options, commit, "--", ...pagesOf.keys());

const targets = [...changedLines(diff)].flatMap(([path, lines]) => {
  const file = join(top, path);
  const pages = (pagesOf.get(file) ?? []).filter((page) => chosen.length === 0 || chosen.includes(page));
  if (pages.length === 0) return [];
  const breaks = breaksOf(file, readFileSync(file, "utf8"), (line) => lines.has(line));
  return breaks.map((one) => ({ file, one, tests: pages.flatMap(testsOf) }));
});

const limits = new Map<string, number>();
for (const tests of new Map(targets.map((target) => [target.tests.join(), target.tests])).values()) {
  const { seconds } = await runTests(tests, 600_000);
  limits.set(tests.join(), (seconds * 3 + 10) * 1000);
  console.log(`${tests.join(" ")}: ${seconds.toFixed(1)} s without a break`);
}

let missed = 0;
for (const [at, { file, one, tests }] of targets.entries()) {
  const { hasPassed } = await runTests(tests, limits.get(tests.join())!, { file, one });
  if ((at + 1) % 10 === 0) console.log(`${at + 1} of ${targets.length}`);
  if (!hasPassed) continue;
  const source = readFileSync(file, "utf8").split("\n")[one.line - 1];
  missed += 1;
  console.log(`\nnot found: ${relative(ROOT, file)}:${one.line}`);
  console.log(`  ${flat(one.old)} → ${flat(one.text) || "(nothing)"}\n  in: ${flat(source)}\n`);
}
console.log(`${targets.length} breaks, of which the tests did not find ${missed}`);
