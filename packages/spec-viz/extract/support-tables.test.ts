import { mkdirSync, mkdtempSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { describe, expect, it } from "vite-plus/test";
import { expectedMark, parseSupport, readSupportTables, type SupportRow, type SupportTable } from "./support-tables.ts";

function directory(files: Record<string, string>): string {
  const root = mkdtempSync(join(tmpdir(), "support-"));
  for (const [file, text] of Object.entries(files)) {
    mkdirSync(join(root, file, ".."), { recursive: true });
    writeFileSync(join(root, file), text);
  }
  return root;
}

const source = "docs/specification/003_dispatcher/command_dispatcher.md";
// The specification has one file, `source`, of 50 lines.
const fiftyLines = (file: string) => (file === source ? 50 : undefined);
const from = (line: number) => `(出どころ: ${source}:${line})`;

describe("parseSupport", () => {
  it("reads the rows as a tree of levels and the features no mark tells", () => {
    // GIVEN: input(string)
    const markdown = [
      "# コマンドディスパッチャ の MySQL 機能への対応",
      "",
      "## 対応表",
      "",
      `- 一部 管理コマンド: SQL を使わないコマンド ${from(10)}`,
      `  - ○ \`ping\`: 接続の生存確認 ${from(11)}`,
      `  - × \`list_objects\`: 一覧 ${from(12)}`,
      `- ○ Expect ブロック: \`Expect.Open\` と \`Expect.Close\` ${from(13)}`,
      "",
      "## ○/× で表せないもの",
      "",
      `- \`args\` の \`V_NULL\`: NULL を埋め込む ${from(14)}`,
    ].join("\n");

    // GIVEN: output(SupportTable)
    const expected: SupportTable = {
      directory: "003_dispatcher",
      rows: [
        {
          mark: "一部",
          name: "管理コマンド",
          description: "SQL を使わないコマンド",
          source: { file: source, line: 10 },
          rows: [
            { mark: "○", name: "`ping`", description: "接続の生存確認", source: { file: source, line: 11 }, rows: [] },
            {
              mark: "×",
              name: "`list_objects`",
              description: "一覧",
              source: { file: source, line: 12 },
              rows: [],
            },
          ],
        },
        {
          mark: "○",
          name: "Expect ブロック",
          description: "`Expect.Open` と `Expect.Close`",
          source: { file: source, line: 13 },
          rows: [],
        },
      ],
      others: [{ name: "`args` の `V_NULL`", description: "NULL を埋め込む", source: { file: source, line: 14 } }],
    };

    // WHEN
    const result = parseSupport(markdown, "003_dispatcher", fiftyLines);

    // THEN
    expect(result).toEqual({ table: expected, errors: [] });
  });

  it("ends the name at the first `: ` outside a code span", () => {
    // GIVEN: input(string)
    const markdown = ["## 対応表", `- ○ \`a: b\` の値: 説明: 続き ${from(1)}`].join("\n");

    // WHEN
    const result = parseSupport(markdown, "x", fiftyLines);

    // THEN
    expect(result.table.rows.map(({ name, description }) => ({ name, description }))).toEqual([
      { name: "`a: b` の値", description: "説明: 続き" },
    ]);
  });

  it("lists every line of a wrong form by its line", () => {
    // GIVEN: input(string)
    const markdown = [
      "## 対応表",
      `- 機能: 印がない ${from(1)}`,
      "- ○ 機能: 出どころがない",
      `- ○ 説明がない ${from(1)}`,
      `- ○ 上: 1 段目 ${from(1)}`,
      `  - ○ 中: 2 段目 ${from(1)}`,
      `    - ○ 下: 3 段目 ${from(1)}`,
      `      - ○ 4 段目: 段が多すぎる ${from(1)}`,
      `   - ○ 字下げ: 2 の倍数でない ${from(1)}`,
      "本文の行",
      "## 別の節",
      "## ○/× で表せないもの",
      `  - 入れ子: 下の段を持たない ${from(1)}`,
    ].join("\n");

    // WHEN
    const result = parseSupport(markdown, "x", fiftyLines);

    // THEN
    expect(result.errors).toEqual([
      "2: a row has no mark (○, × or 一部)",
      "3: an item has no source (出どころ: <file>:<line>) at its end",
      "4: an item has no description after its name and `: `",
      "8: a row of level 4: a table has 3 levels at most",
      "9: an item is indented by two spaces for each level",
      "10: not an item of a list of a section",
      "11: unknown section 別の節",
      "13: an item of the features no mark tells has no level below it",
    ]);
  });

  it("lists a source that is not a file of the specification or is past the end of its file", () => {
    // GIVEN: input(string)
    const markdown = [
      "## 対応表",
      `- ○ 行が多すぎる: 説明 ${from(51)}`,
      "- ○ ない: 説明 (出どころ: docs/specification/none.md:1)",
      "## ○/× で表せないもの",
      `- 行 0: 説明 ${from(0)}`,
    ].join("\n");

    // WHEN
    const result = parseSupport(markdown, "x", fiftyLines);

    // THEN
    expect(result.errors).toEqual([
      `2: the source ${source}:51 is past the end of the file (50 lines)`,
      "3: the source docs/specification/none.md is not a file of the specification",
      `5: the source ${source}:0 is past the end of the file (50 lines)`,
    ]);
  });

  it("lists a mark that does not match the rows below it, and 一部 on a row without rows below it", () => {
    // GIVEN: input(string)
    const markdown = [
      "## 対応表",
      `- × 下がすべて ○: 説明 ${from(1)}`,
      `  - ○ a: 説明 ${from(1)}`,
      `  - 一部 混ざる: 説明 ${from(1)}`,
      `    - ○ b: 説明 ${from(1)}`,
      `    - × c: 説明 ${from(1)}`,
      `- 一部 下がない: 説明 ${from(1)}`,
    ].join("\n");

    // WHEN
    const result = parseSupport(markdown, "x", fiftyLines);

    // THEN
    expect(result.errors).toEqual([
      "2: the mark × does not match the rows below it (一部)",
      "7: 一部 is the mark of a row with rows below it",
    ]);
  });

  it("lists a file without a row", () => {
    // GIVEN: input(string)
    const markdown = ["# 題", "## ○/× で表せないもの", `- a: 説明 ${from(1)}`].join("\n");

    // WHEN
    const result = parseSupport(markdown, "x", fiftyLines);

    // THEN
    expect(result.errors).toEqual(["1: no row under ## 対応表"]);
  });
});

describe("expectedMark", () => {
  const row = (mark: SupportRow["mark"]): SupportRow => ({
    mark,
    name: "a",
    description: "b",
    source: { file: source, line: 1 },
    rows: [],
  });

  it("is ○ when the rows are all ○, × when they are all ×, and 一部 otherwise", () => {
    // WHEN
    const result = [
      expectedMark([row("○"), row("○")]),
      expectedMark([row("×"), row("×")]),
      expectedMark([row("○"), row("×")]),
      expectedMark([row("一部")]),
    ];

    // THEN
    expect(result).toEqual(["○", "×", "一部", "一部"]);
  });
});

describe("readSupportTables", () => {
  it("reads the files in the order of their names, checking their sources against the specification", () => {
    // GIVEN
    const spec = directory({ "003_dispatcher/command_dispatcher.md": "1\n2\n3\n", "errors/errors.md": "1\n" });
    const dir = directory({
      "errors.md": "## 対応表\n- ○ 書式: 説明 (出どころ: docs/specification/errors/errors.md:1)\n",
      "003_dispatcher.md": `## 対応表\n- × ping: 説明 (出どころ: ${source}:3)\n`,
      "notes.txt": "",
    });

    // WHEN
    const result = readSupportTables(dir, spec);

    // THEN
    expect(result.map((table) => [table.directory, table.rows.map((row) => row.name)])).toEqual([
      ["003_dispatcher", ["ping"]],
      ["errors", ["書式"]],
    ]);
  });

  it("fails listing the errors of every file by its file and line", () => {
    // GIVEN
    const spec = directory({ "003_dispatcher/command_dispatcher.md": "1\n2\n3\n" });
    const dir = directory({
      "001_protocol.md":
        "## 対応表\n- 機能: 印がない (出どころ: docs/specification/003_dispatcher/command_dispatcher.md:1)\n",
      "003_dispatcher.md": `## 対応表\n- ○ ping: 説明 (出どころ: ${source}:4)\n`,
    });

    // WHEN
    const result = () => readSupportTables(dir, spec);

    // THEN
    expect(result).toThrow("support/001_protocol.md:2: a row has no mark (○, × or 一部)");
    expect(result).toThrow(`support/003_dispatcher.md:2: the source ${source}:4 is past the end of the file (3 lines)`);
  });
});
