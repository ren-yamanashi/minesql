import { readdirSync, readFileSync } from "node:fs";
import { join, relative } from "node:path";
import { fileURLToPath } from "node:url";
import { describe, expect, it } from "vite-plus/test";

const packageDir = fileURLToPath(new URL("..", import.meta.url));

/** The most lines a file of the code may have. */
const lineLimit = 250;
/**
 * The files over the limit when the limit began to be checked, each with the lines it has: it may not grow, and its
 * ceiling goes down with it as it shrinks.
 */
const lineCeilings: Record<string, number> = {
  "src/styles/relation.css": 263,
  "src/styles/stage.css": 275,
};

/** The directories that hold no code of the site: the installed packages, the build and the generated model. */
const notCode = new Set(["node_modules", "dist", ".generated"]);

function files(dir: string): string[] {
  return readdirSync(dir, { withFileTypes: true }).flatMap((entry) => {
    if (notCode.has(entry.name)) return [];
    const path = join(dir, entry.name);
    return entry.isDirectory() ? files(path) : [path];
  });
}

/** The lines of a text, its last line counted though no line break ends it. */
function lineCount(text: string): number {
  if (text === "") return 0;
  return text.split("\n").length - (text.endsWith("\n") ? 1 : 0);
}

/** The lines of each file of the code but the tests, by its path from the package. */
function codeLines(): Map<string, number> {
  return new Map(
    files(packageDir)
      .map((path) => relative(packageDir, path))
      .filter((file) => /\.(ts|tsx|css)$/.test(file) && !/\.test(-helper)?\.ts$/.test(file))
      .map((file) => [file, lineCount(readFileSync(join(packageDir, file), "utf8"))]),
  );
}

/**
 * The ceilings that are no longer the lines of their files, each with what to do: remove the ceiling of a file that is
 * not a file of the code or has no more lines than the limit, and lower the ceiling of a file that has fewer lines.
 */
function staleCeilings(ceilings: Record<string, number>, lines: Map<string, number>): string[] {
  return Object.entries(ceilings).flatMap(([file, ceiling]) => {
    const count = lines.get(file);
    if (count === undefined) return [`${file}: not a file of the code, so remove its ceiling`];
    if (count <= lineLimit) return [`${file}: ${count} lines, no more than ${lineLimit}, so remove its ceiling`];
    if (count < ceiling) return [`${file}: ${count} lines, fewer than its ceiling ${ceiling}, so lower it to ${count}`];
    return [];
  });
}

describe("lineCount", () => {
  it.each<[string, number]>([
    ["", 0],
    ["a\n", 1],
    ["a\nb", 2],
    ["a\n\nb\n", 3],
  ])("counts the lines of %j as %i", (text, expected) => {
    // GIVEN: input(string)
    const input: string = text;

    // WHEN
    const result = lineCount(input);

    // THEN
    expect(result).toBe(expected);
  });
});

describe("staleCeilings", () => {
  it("names the ceilings to remove and to lower, and none whose file has as many lines as its ceiling", () => {
    // GIVEN
    const ceilings = { "gone.css": 260, "short.css": 270, "shrunk.css": 280, "kept.css": 290 };
    const lines = new Map([
      ["short.css", lineLimit],
      ["shrunk.css", 270],
      ["kept.css", 290],
    ]);

    // WHEN
    const result = staleCeilings(ceilings, lines);

    // THEN
    expect(result).toEqual([
      "gone.css: not a file of the code, so remove its ceiling",
      `short.css: ${lineLimit} lines, no more than ${lineLimit}, so remove its ceiling`,
      "shrunk.css: 270 lines, fewer than its ceiling 280, so lower it to 270",
    ]);
  });
});

describe("the files of the code", () => {
  it(`have at most ${lineLimit} lines each but the tests, and the files over it no more than their ceilings`, () => {
    // GIVEN
    const lines = codeLines();

    // WHEN
    const over = [...lines].flatMap(([file, count]) => {
      const most = lineCeilings[file] ?? lineLimit;
      return count > most ? [`${file}: ${count} lines, more than ${most}`] : [];
    });

    // THEN
    expect(over).toEqual([]);
  });

  it("have ceilings that are the lines of their files, lowered as the files shrink and removed as they go", () => {
    // GIVEN
    const lines = codeLines();

    // WHEN
    const stale = staleCeilings(lineCeilings, lines);

    // THEN
    expect(stale).toEqual([]);
  });
});
