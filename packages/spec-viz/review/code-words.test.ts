import { readdirSync, readFileSync } from "node:fs";
import { join, relative, sep } from "node:path";
import { fileURLToPath } from "node:url";
import { describe, expect, it } from "vite-plus/test";

const packageDir = fileURLToPath(new URL("..", import.meta.url));
const thisFile = relative(packageDir, fileURLToPath(import.meta.url));

/**
 * The words the code may not write, each with the pattern that finds it: the words of the plans of the work, which mean
 * nothing to a reader of the code, and the names of products other than MySQL, MineSQL and the tools the site uses. A
 * word added here is looked for in every file of the code.
 */
const rejectedWords: [string, RegExp][] = [
  ["a numbered cycle of the work", /\bcycle\s*-?\d/i],
  ["サイクル", /(?<!ライフ)サイクル/],
  ["論点", /論点/],
  ["依頼書", /依頼書/],
  ["指示書", /指示書/],
  ["計画書", /計画書/],
  ["完了報告", /完了報告/],
  ["ロードマップ", /ロードマップ/],
  ["暫定", /暫定/],
  ["TODO", /\bTODO\b/],
  ["a numbered phase of the work", /\bphase\s*\d/i],
  ["a numbered group of the work", /\bgroup\s*\d/i],
  ["the symbol of a part of the work", /\bP\d+[a-z]?\b/],
  ["a path of the documents of the work", /\.claude\//],
  ["a request or a report of the work", /[\w-]-(request|report)\.md\b/],
  ["MariaDB", /\bmariadb\b/i],
];

/**
 * The files of the code: the scripts, the styles, the page, the settings, and the YAML files of `texts/` (the words of
 * the pages and of the shared parts, with their comments).
 */
const codeFile = (file: string) =>
  /\.(ts|tsx|css|html|json)$/.test(file) || (file.split(sep)[0] === "texts" && file.endsWith(".yaml"));
/** The directories that hold no code of the site: the installed packages, the build and the generated model. */
const notCode = new Set(["node_modules", "dist", ".generated"]);

function files(dir: string): string[] {
  return readdirSync(dir, { withFileTypes: true }).flatMap((entry) => {
    if (notCode.has(entry.name)) return [];
    const path = join(dir, entry.name);
    return entry.isDirectory() ? files(path) : [path];
  });
}

/** Each line of the text that writes a rejected word, as `<line>: <what> (<the words found>)`. */
function rejectedIn(text: string): string[] {
  return text.split("\n").flatMap((line, index) =>
    rejectedWords.flatMap(([what, pattern]) => {
      const found = pattern.exec(line);
      return found ? [`${index + 1}: ${what} (${found[0]})`] : [];
    }),
  );
}

describe("rejectedIn", () => {
  it("finds each rejected word by the line that writes it", () => {
    // GIVEN: input(string)
    const text = [
      "cycle 3, Cycle10, サイクル, 論点 4, 依頼書, 指示書, 計画書, 完了報告, ロードマップ, 暫定",
      "// TODO: Phase 7, Group 4b, P10, .claude/tasks, timeline-request.md, MariaDB",
    ].join("\n");

    // WHEN
    const result = rejectedIn(text);

    // THEN
    expect(result).toEqual([
      "1: a numbered cycle of the work (cycle 3)",
      "1: サイクル (サイクル)",
      "1: 論点 (論点)",
      "1: 依頼書 (依頼書)",
      "1: 指示書 (指示書)",
      "1: 計画書 (計画書)",
      "1: 完了報告 (完了報告)",
      "1: ロードマップ (ロードマップ)",
      "1: 暫定 (暫定)",
      "2: TODO (TODO)",
      "2: a numbered phase of the work (Phase 7)",
      "2: a numbered group of the work (Group 4)",
      "2: the symbol of a part of the work (P10)",
      "2: a path of the documents of the work (.claude/)",
      "2: a request or a report of the work (e-request.md)",
      "2: MariaDB (MariaDB)",
    ]);
  });

  it("finds none in the words the code does write: a cycle of a graph, a life cycle, a report of an error, a phase without a number, a name ending in Group, a model named request, and MySQL's names", () => {
    // GIVEN: input(string)
    const text = [
      "a node with two parents or in a cycle; 接続のライフサイクル; 構文エラーを報告する",
      "the command phase; LayoutGroup; protocol/request.md; InnoDB; MySQL; MineSQL",
    ].join("\n");

    // WHEN
    const result = rejectedIn(text);

    // THEN
    expect(result).toEqual([]);
  });
});

describe("the files of the code", () => {
  it("write none of the rejected words, in the comments, the names of the tests and the words shown too", () => {
    // GIVEN
    const code = files(packageDir)
      .map((path) => relative(packageDir, path))
      .filter((file) => codeFile(file) && file !== thisFile);

    // WHEN
    const found = code.flatMap((file) =>
      rejectedIn(readFileSync(join(packageDir, file), "utf8")).map((at) => `${file}:${at}`),
    );

    // THEN
    expect(found).toEqual([]);
  });
});
