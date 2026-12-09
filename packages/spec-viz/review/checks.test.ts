import { tmpdir } from "node:os";
import { describe, expect, it } from "vite-plus/test";
import { type CheckResult, checkLine, notRun, reviewSummary, runCheck } from "./checks.ts";

const node = (code: string) => [process.execPath, "-e", code];

describe("runCheck", () => {
  it("passes a check whose command ends with 0, keeping what it writes", async () => {
    // GIVEN
    const check = { name: "ok", command: node("console.log('fine')") };

    // WHEN
    const result = await runCheck(check, tmpdir());

    // THEN
    expect({ name: result.name, passed: result.passed, output: result.output }).toEqual({
      name: "ok",
      passed: true,
      output: "fine\n",
    });
  });

  it("fails a check whose command ends with another code, keeping its output and its errors", async () => {
    // GIVEN
    const check = { name: "bad", command: node("console.log('a.ts: 251 lines'); console.error('x'); process.exit(3)") };

    // WHEN
    const result = await runCheck(check, tmpdir());

    // THEN
    expect({ passed: result.passed, output: result.output.split("\n").sort() }).toEqual({
      passed: false,
      output: ["", "a.ts: 251 lines", "x"],
    });
  });

  it("fails a check whose command cannot start, with the reason", async () => {
    // GIVEN
    const check = { name: "missing", command: ["a-command-that-is-not-there"] };

    // WHEN
    const result = await runCheck(check, tmpdir());

    // THEN
    expect({ passed: result.passed, output: result.output }).toEqual({
      passed: false,
      output: "spawn a-command-that-is-not-there ENOENT\n",
    });
  });
});

describe("checkLine and reviewSummary", () => {
  const result = (name: string, passed: boolean, seconds: number): CheckResult => ({
    name,
    passed,
    seconds,
    output: "",
  });

  it("marks each check as passed or failed with how long it took", () => {
    // GIVEN
    const results = [result("format", true, 1.24), result("tests", false, 60)];

    // WHEN
    const lines = results.map(checkLine);

    // THEN
    expect(lines).toEqual(["✓ format (1.2 s)", "✗ tests (60.0 s)"]);
  });

  it("ends a review whose checks all passed with their count and time", () => {
    // GIVEN
    const results = [result("format", true, 1), result("tests", true, 2.5)];

    // WHEN
    const summary = reviewSummary(results, true);

    // THEN
    expect(summary).toEqual(["Review passed: 2 checks in 3.5 s"]);
  });

  it("ends a review with a failed check by naming each check that failed", () => {
    // GIVEN
    const results = [result("format", true, 1), result("tests", false, 2), result("build", false, 3)];

    // WHEN
    const summary = reviewSummary(results, true);

    // THEN
    expect(summary).toEqual([
      "Review failed: 2 of 3 checks in 6.0 s",
      "  ✗ tests (its output is above)",
      "  ✗ build (its output is above)",
    ]);
  });

  it("passes a review whose checks all passed though it could not compare with the merge base, saying so on its last line", () => {
    // GIVEN
    const results = [result("format", true, 1), result("tests", true, 2.5)];

    // WHEN
    const summary = reviewSummary(results, false);

    // THEN
    expect(summary).toEqual([
      "Review passed: 2 checks in 3.5 s, but the words of the pages and the counts of coverage were not compared with the merge base",
    ]);
  });

  it("says that it could not compare with the merge base in a review with a failed check too", () => {
    // GIVEN
    const results = [result("format", true, 1), result("tests", false, 2)];

    // WHEN
    const summary = reviewSummary(results, false);

    // THEN
    expect(summary).toEqual([
      "Review failed: 1 of 2 checks in 3.0 s, and the words of the pages and the counts of coverage were not compared with the merge base",
      "  ✗ tests (its output is above)",
    ]);
  });
});

describe("notRun", () => {
  const pages = { name: "pages in a browser", command: ["true"], needs: "build" };
  const build = (passed: boolean): CheckResult => ({ name: "build", passed, seconds: 40, output: "" });

  it("fails a check without running it when the check it needs has failed", () => {
    // WHEN
    const result = notRun(pages, [build(false)]);

    // THEN
    expect(result).toEqual({
      name: "pages in a browser",
      passed: false,
      seconds: 0,
      output: "Not run, as the build failed\n",
    });
  });

  it("lets a check run when the check it needs has passed, and a check that needs none", () => {
    // WHEN
    const results = [notRun(pages, [build(true)]), notRun({ name: "format", command: ["true"] }, [build(false)])];

    // THEN
    expect(results).toEqual([undefined, undefined]);
  });
});
