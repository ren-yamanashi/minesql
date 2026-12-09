import { spawn } from "node:child_process";

/** A check of the review: its name and the command that runs it, which ends with a code other than 0 to fail. */
export interface Check {
  name: string;
  command: string[];
  /** The check that has to pass before this one runs: the build, for a check of what it built. */
  needs?: string;
  /** Whether its output is shown when it passes too, for what it lists without failing on it. */
  listsWhenPassed?: boolean;
}

export interface CheckResult {
  name: string;
  passed: boolean;
  seconds: number;
  /** What the command wrote to its output and to its errors, in the order written. */
  output: string;
}

/** Runs the check's command in `cwd`, keeping what it writes instead of showing it. */
export function runCheck({ name, command }: Check, cwd: string): Promise<CheckResult> {
  const [program = "", ...args] = command;
  const started = performance.now();
  return new Promise((resolve) => {
    const written: Buffer[] = [];
    const child = spawn(program, args, { cwd });
    child.stdout.on("data", (chunk: Buffer) => written.push(chunk));
    child.stderr.on("data", (chunk: Buffer) => written.push(chunk));
    const end = (passed: boolean, error = "") => {
      const output = `${Buffer.concat(written).toString("utf8")}${error}`;
      resolve({ name, passed, seconds: (performance.now() - started) / 1000, output });
    };
    child.on("error", (error) => end(false, `${error.message}\n`));
    child.on("close", (code) => end(code === 0));
  });
}

/** The result of a check that is not run, as the check it needs has failed; undefined when it is to run. */
export function notRun({ name, needs }: Check, results: CheckResult[]): CheckResult | undefined {
  const needed = results.find((result) => result.name === needs);
  if (!needed || needed.passed) return undefined;
  return { name, passed: false, seconds: 0, output: `Not run, as the ${needed.name} failed\n` };
}

/** The line of a check that has run: whether it passed, its name and how long it took. */
export function checkLine({ name, passed, seconds }: CheckResult): string {
  return `${passed ? "✓" : "✗"} ${name} (${seconds.toFixed(1)} s)`;
}

/**
 * The lines that end the review: how long it took and whether every check passed, or which failed, and that the
 * measures were not compared with the merge base when they could not be (`compared` false), which does not fail the
 * review. The output of a failed check, shown with its line, names what failed it.
 */
export function reviewSummary(results: CheckResult[], compared: boolean): string[] {
  const seconds = results.reduce((sum, result) => sum + result.seconds, 0).toFixed(1);
  const failed = results.filter((result) => !result.passed).map((result) => result.name);
  const uncompared = (joint: string) =>
    compared
      ? ""
      : `, ${joint} the words of the pages and the counts of coverage were not compared with the merge base`;
  if (failed.length === 0) return [`Review passed: ${results.length} checks in ${seconds} s${uncompared("but")}`];
  return [
    `Review failed: ${failed.length} of ${results.length} checks in ${seconds} s${uncompared("and")}`,
    ...failed.map((name) => `  ✗ ${name} (its output is above)`),
  ];
}
