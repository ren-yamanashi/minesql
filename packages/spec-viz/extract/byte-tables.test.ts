import { describe, expect, it } from "vite-plus/test";
import { type ByteTable, byteTableIds, documentTables, tableTitle, type UnreadTable } from "./byte-tables.ts";
import { parseMarkdown } from "./markdown.ts";

describe("documentTables", () => {
  it("reads a table of 欄 / オフセット / 大きさ / 意味, takes its name from the text before it, and remembers the table right below", () => {
    // GIVEN: input(string)
    const markdown: string = [
      "- ページの配置は次のとおり (オフセットはページの先頭から)",
      "",
      "  | 欄 | オフセット | 大きさ | 意味 |",
      "  | --- | --- | --- | --- |",
      "  | ヘッダー | 0 | 38 | 下の表の欄 |",
      "  | 本体 | 38 | 可変 | `レコード` を積む |",
      "",
      "- ヘッダーの欄は次のとおり",
      "",
      "  | 欄 | 大きさ (バイト) | 意味 |",
      "  | --- | --- | --- |",
      "  | 番号 | 4 | ページ番号 |",
    ].join("\n");

    // GIVEN: output(ByteTable[])
    const expected: ByteTable[] = [
      {
        id: "a/p.md#1",
        title: "ページの配置",
        fields: [
          { name: "ヘッダー", offset: "0", size: "38", meaning: "下の表の欄" },
          { name: "本体", offset: "38", size: "可変", meaning: "`レコード` を積む" },
        ],
        below: "a/p.md#2",
      },
      { id: "a/p.md#2", title: "ヘッダー", fields: [{ name: "番号", size: "4", meaning: "ページ番号" }] },
    ];

    // WHEN
    const result = documentTables(markdown, "a/p.md");

    // THEN
    expect(result).toEqual({ tables: expected, unread: [] });
  });

  it("does not remember the table right below when it is not a byte table", () => {
    // GIVEN: input(string)
    const markdown: string = [
      "先頭は次のとおり",
      "",
      "| 欄 | 大きさ | 意味 |",
      "| --- | --- | --- |",
      "| フラグ | 4 | 下の表のビット |",
      "",
      "| ビット | 意味 |",
      "| --- | --- |",
      "| 0 | 印 |",
    ].join("\n");

    // WHEN
    const result = documentTables(markdown, "a.md");

    // THEN
    expect(result.tables[0]?.below).toBeUndefined();
  });

  it("returns as unread a table of other columns and a table whose offset and size do not meet the next field", () => {
    // GIVEN: input(string)
    const markdown: string = [
      "レコードヘッダーは次のとおり",
      "",
      "| 欄 | 位置 | 大きさ | 意味 |",
      "| --- | --- | --- | --- |",
      "| 種類 | 起点 − 3 | 3 ビット | 値 |",
      "",
      "ブロックの欄は次のとおり",
      "",
      "| 欄 | オフセット | 大きさ | 意味 |",
      "| --- | --- | --- | --- |",
      "| フラグ | 48 | 4 | 印 |",
      "| チェックサム | 508 | 4 | CRC |",
    ].join("\n");

    // GIVEN: output(UnreadTable[])
    const expected: UnreadTable[] = [
      { id: "a.md#1", title: "レコードヘッダー", reason: "the columns are 欄 / 位置 / 大きさ / 意味" },
      {
        id: "a.md#2",
        title: "ブロック",
        reason: "フラグ at 48 of 4 bytes does not end where チェックサム starts (508)",
      },
    ];

    // WHEN
    const result = documentTables(markdown, "a.md");

    // THEN
    expect(result).toEqual({ tables: [], unread: expected });
  });

  it("checks that negative offsets from the end also meet the sizes", () => {
    // GIVEN: input(string)
    const markdown: string = [
      "トレーラーの欄は次のとおり",
      "",
      "| 欄 | オフセット | 大きさ | 意味 |",
      "| --- | --- | --- | --- |",
      "| チェックサム | −8 | 4 | 値 |",
      "| LSN | −4 | 4 | 下位 |",
    ].join("\n");

    // WHEN
    const result = documentTables(markdown, "a.md");

    // THEN
    expect(result.unread).toEqual([]);
    expect(result.tables[0]?.fields.map((field) => field.offset)).toEqual(["−8", "−4"]);
  });

  it("returns as unread a table with two fields of the same name", () => {
    // GIVEN: input(string)
    const markdown: string = ["| 欄 | 大きさ | 意味 |", "| --- | --- | --- |", "| a | 1 | x |", "| a | 2 | y |"].join(
      "\n",
    );

    // WHEN
    const result = documentTables(markdown, "a.md");

    // THEN
    expect(result.unread.map((table) => table.reason)).toEqual(["the field a is in the table twice"]);
  });
});

describe("tableTitle", () => {
  it("names the table with what comes before 「の欄は次のとおり」, without the note in parentheses at the end", () => {
    // WHEN
    // THEN
    expect(tableTitle("ディクショナリヘッダーの欄は次のとおり (オフセットはページの先頭から)")).toBe(
      "ディクショナリヘッダー",
    );
  });

  it("names the table with the subject of 「は…、欄は次のとおり」", () => {
    // WHEN
    // THEN
    expect(tableTitle("extent 記述子は 40 バイトで、欄は次のとおり")).toBe("extent 記述子");
  });

  it("names the table with the subject of 「は次のとおり」", () => {
    // WHEN
    // THEN
    expect(tableTitle("インデックスの情報は次のとおり (8.0.30 以降の形)")).toBe("インデックスの情報");
  });

  it("names the table with the subject of 「は、…次の欄を持つ」", () => {
    // WHEN
    // THEN
    expect(tableTitle("undo ページのヘッダーは、どの undo ページでも次の欄を持つ")).toBe("undo ページのヘッダー");
  });

  it("names the table with the whole text when no form matches", () => {
    // WHEN
    // THEN
    expect(tableTitle("記録は次の順にバイトを並べる")).toBe("記録は次の順にバイトを並べる");
  });
});

describe("byteTableIds", () => {
  it("gives only the tables with the columns of a byte table the same IDs as documentTables", () => {
    // GIVEN: input(string)
    const markdown = [
      "| 名前 | 値 |",
      "| --- | --- |",
      "| a | b |",
      "",
      "フレームの欄は次のとおり",
      "",
      "| 欄 | 大きさ | 意味 |",
      "| --- | --- | --- |",
      "| `length` | 4 | 長さ |",
    ].join("\n");

    // WHEN
    const result = byteTableIds(parseMarkdown(markdown), "a.md");

    // THEN
    expect([...result.values()]).toEqual(documentTables(markdown, "a.md").tables.map((table) => table.id));
    expect([...result.values()]).toEqual(["a.md#1"]);
  });
});
