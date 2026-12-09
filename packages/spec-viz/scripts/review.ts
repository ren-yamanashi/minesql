import { spawnSync } from "node:child_process";
import {
  copyFileSync,
  existsSync,
  mkdirSync,
  mkdtempSync,
  readdirSync,
  readFileSync,
  rmSync,
  writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join, relative } from "node:path";
import { fileURLToPath } from "node:url";
import { measureChanges } from "../review/changes.ts";
import { type Check, type CheckResult, checkLine, notRun, reviewSummary, runCheck } from "../review/checks.ts";
import { inWorktree, mergeBase } from "../review/merge-base.ts";

// Runs the checks a change has to pass, one after another, showing the output of each that fails, and fails when any
// does. The tests check the lines and the words of the code too (review/code-lines.test.ts, review/code-words.test.ts),
// and the last check opens the pages the build made in a browser (scripts/review-pages.ts). Then lists the pages whose
// words and the groups whose counts of `vp run coverage` differ between the merge base with main and the working tree,
// which the review does not fail on, and writes the differences in full to differencesFile. When it cannot compare
// them, the last line says so, which the review does not fail on either.
const checks: Check[] = [
  { name: "format", command: ["vp", "fmt", "--check"] },
  { name: "types and lint", command: ["vp", "run", "check"] },
  { name: "tests", command: ["vp", "run", "test"] },
  { name: "build", command: ["vp", "run", "build"] },
  {
    name: "pages in a browser",
    command: [process.execPath, "scripts/review-pages.ts"],
    needs: "build",
    listsWhenPassed: true,
  },
];
const packageDir = fileURLToPath(new URL("..", import.meta.url));
const differencesFile = join(packageDir, ".review", "merge-base.diff");
/** The files the measures are taken with, copied into the merge base so that both sides take the words by one rule. */
const measuringFiles = ["scripts/review-measures.ts", "review/measures.ts", "review/page-words.ts"];
/** The counting of `vp run coverage` as a function, copied only into a merge base older than it. */
const countingFile = "plugins/site-coverage.ts";

const results: CheckResult[] = [];
for (const check of checks) {
  console.log(`… ${check.name}`);
  const result = notRun(check, results) ?? (await runCheck(check, packageDir));
  console.log(checkLine(result));
  if (!result.passed || check.listsWhenPassed) console.log(result.output.trimEnd());
  results.push(result);
}
console.log("… the words of the pages and the counts of coverage against the merge base with main");
const started = performance.now();
const comparison = await changesFromMergeBase().then(
  (lines) => ({ compared: true, lines }),
  (error: unknown) => ({
    compared: false,
    lines: [`Could not compare them: ${error instanceof Error ? error.message : String(error)}`],
  }),
);
for (const line of comparison.lines) console.log(line);
console.log(`(compared in ${((performance.now() - started) / 1000).toFixed(1)} s)`);
console.log("");
for (const line of reviewSummary(results, comparison.compared)) console.log(line);
process.exitCode = results.every((result) => result.passed) ? 0 : 1;

async function changesFromMergeBase(): Promise<string[]> {
  const { root, commit } = mergeBase(packageDir);
  const measures = mkdtempSync(join(tmpdir(), "spec-viz-measures-"));
  try {
    await measure(packageDir, join(measures, "working-tree"));
    const inRepo = relative(root, packageDir);
    await inWorktree(root, commit, ["node_modules", join(inRepo, "node_modules")], async (tree) => {
      const baseDir = join(tree, inRepo);
      const copied = existsSync(join(baseDir, countingFile)) ? measuringFiles : [...measuringFiles, countingFile];
      for (const file of copied) {
        mkdirSync(dirname(join(baseDir, file)), { recursive: true });
        copyFileSync(join(packageDir, file), join(baseDir, file));
      }
      await measure(baseDir, join(measures, "merge-base"));
    });
    const changed = measureChanges(
      readMeasures(join(measures, "merge-base")),
      readMeasures(join(measures, "working-tree")),
    );
    writeDifferences(measures);
    const base = `the merge base ${commit.slice(0, 8)}`;
    if (changed.length === 0) return [`No page's words and no group's counts changed from ${base}`];
    return [
      `Changed from ${base} to the working tree:`,
      ...changed.map((line) => `  ${line}`),
      "In full:",
      differencesFile,
    ];
  } finally {
    rmSync(measures, { recursive: true, force: true });
  }
}

async function measure(dir: string, out: string): Promise<void> {
  const command = [process.execPath, "scripts/review-measures.ts", out];
  const result = await runCheck({ name: "measures", command }, dir);
  if (!result.passed) throw new Error(`the measures in ${dir} failed:\n${result.output.trimEnd()}`);
}

function readMeasures(dir: string): Map<string, string> {
  const files = readdirSync(dir, { recursive: true, encoding: "utf8" }).filter((file) => file.endsWith(".txt"));
  return new Map(files.map((file) => [file, readFileSync(join(dir, file), "utf8")]));
}

/** Writes the differences of the measures in full as `git diff` shows them, which ends with 1 when they differ. */
function writeDifferences(measures: string): void {
  const diff = spawnSync("git", ["diff", "--no-index", "--no-color", "merge-base", "working-tree"], {
    cwd: measures,
    encoding: "utf8",
    maxBuffer: 256 * 1024 * 1024,
  });
  if (diff.status !== 0 && diff.status !== 1) throw new Error(`git diff failed: ${diff.stderr}`);
  mkdirSync(dirname(differencesFile), { recursive: true });
  writeFileSync(differencesFile, diff.stdout);
}
