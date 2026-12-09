import { readdirSync, readFileSync } from "node:fs";
import { join, relative } from "node:path";
import { fileURLToPath } from "node:url";
import { describe, expect, it } from "vite-plus/test";

const packageDir = fileURLToPath(new URL("..", import.meta.url));

/** The most lines a file of the code may have. */
const lineLimit = 250;
/** The files over the limit when the limit began to be checked, with the lines they had then: they may not grow. */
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

describe("the files of the code", () => {
  it(`have at most ${lineLimit} lines each but the tests, and the files over it no more than their ceilings`, () => {
    // GIVEN
    const code = files(packageDir)
      .map((path) => relative(packageDir, path))
      .filter((file) => /\.(ts|tsx|css)$/.test(file) && !/\.test(-helper)?\.ts$/.test(file));

    // WHEN
    const over = code.flatMap((file) => {
      const lines = lineCount(readFileSync(join(packageDir, file), "utf8"));
      const most = lineCeilings[file] ?? lineLimit;
      return lines > most ? [`${file}: ${lines} lines, more than ${most}`] : [];
    });

    // THEN
    expect(over).toEqual([]);
  });
});
