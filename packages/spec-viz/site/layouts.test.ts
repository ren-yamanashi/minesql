import { describe, expect, it } from "vite-plus/test";
import type { TableTexts } from "../c4/texts.ts";
import type { TableGroup } from "../extract/module-tables.ts";
import {
  generatedTableTexts,
  generatedUndrawn,
  type LayoutGroup,
  type LayoutTable,
  pageLayouts,
  withTablePages,
} from "./layouts.ts";

const groups: TableGroup[] = [
  {
    part: "ページ",
    tables: [
      {
        id: "p.md#1",
        title: "配置",
        fields: [
          { name: "ヘッダー", offset: "0", size: "38", meaning: "下の表の欄" },
          { name: "segment header", offset: "38", size: "10", meaning: "segment" },
          { name: "本体", offset: "48", size: "可変", meaning: "レコード" },
        ],
        below: "p.md#2",
      },
      { id: "p.md#2", title: "ページヘッダー", fields: [{ name: "番号", size: "4", meaning: "ページ番号" }] },
    ],
    unread: [],
  },
  {
    part: "undo",
    tables: [{ id: "u.md#1", title: "segment header", fields: [{ name: "ID", size: "8", meaning: "ID" }] }],
    unread: [],
  },
];

const texts: Record<string, TableTexts> = generatedTableTexts(groups);

describe("generatedTableTexts", () => {
  it("writes out, for each table, its name and the meanings of its fields in the specification", () => {
    // WHEN
    const result = generatedTableTexts(groups);

    // THEN
    expect(result["p.md#2"]).toEqual({ title: "ページヘッダー", fields: { 番号: "ページ番号" } });
    expect(Object.keys(result)).toEqual(["p.md#1", "p.md#2", "u.md#1"]);
  });
});

describe("generatedUndrawn", () => {
  it("writes out, for each table that cannot be drawn, why it could not be read", () => {
    // GIVEN: input(TableGroup[])
    const withUnread: TableGroup[] = [
      ...groups,
      { tables: [], unread: [{ id: "r.md#1", title: "ブロック 0", reason: "欄が足りない" }] },
    ];

    // WHEN
    const result = generatedUndrawn(withUnread);

    // THEN
    expect(result).toEqual({ "r.md#1": "欄が足りない" });
  });
});

describe("pageLayouts", () => {
  it("makes fields open the table below and the table of the same name, and gives a field sized by a number its byte count", () => {
    // GIVEN: output(LayoutGroup)
    const expected: LayoutGroup = {
      part: "ページ",
      tables: [
        {
          id: "p.md#1",
          title: "配置",
          fields: [
            { name: "ヘッダー", offset: "0", size: "38", bytes: 38, meaning: "下の表の欄", opens: "p.md#2" },
            { name: "segment header", offset: "38", size: "10", bytes: 10, meaning: "segment", opens: "u.md#1" },
            { name: "本体", offset: "48", size: "可変", meaning: "レコード" },
          ],
        },
        {
          id: "p.md#2",
          title: "ページヘッダー",
          fields: [{ name: "番号", size: "4", bytes: 4, meaning: "ページ番号" }],
        },
      ],
    };

    // WHEN
    const result = pageLayouts(groups, texts, "storage");

    // THEN
    expect(result[0]).toEqual(expected);
  });

  it("uses the names and meanings of the texts, and opens the tables the texts say a field opens", () => {
    // GIVEN: input(Record<string, TableTexts>)
    const edited: Record<string, TableTexts> = {
      ...texts,
      "p.md#1": {
        title: "ページの配置",
        fields: { ヘッダー: "", "segment header": "", 本体: "積む" },
        opens: { 本体: "p.md#2" },
      },
    };

    // WHEN
    const result = pageLayouts(groups, edited, "storage");

    // THEN
    const table = result[0]?.tables[0];
    expect(table?.title).toBe("ページの配置");
    expect(table?.fields[2]).toMatchObject({ meaning: "積む", opens: "p.md#2" });
  });

  it("throws listing all drifts when the tables or fields of the texts and the specification disagree", () => {
    // GIVEN: input(Record<string, TableTexts>)
    const edited: Record<string, TableTexts> = {
      "p.md#1": {
        title: "配置",
        fields: { ヘッダー: "", "segment header": "", 余分: "" },
        opens: { 本体: "x.md#1", 余分2: "p.md#2" },
      },
      "p.md#2": { title: "ページヘッダー", fields: { 番号: "" } },
      "z.md#1": { title: "ない表", fields: {} },
    };

    // WHEN
    // THEN
    expect(() => pageLayouts(groups, edited, "storage")).toThrow(
      [
        "the texts do not match the specification:",
        "storage layouts: z.md#1 is not in the specification",
        "storage p.md#1: no text for 本体",
        "storage p.md#1: 余分 is not in the specification",
        "storage p.md#1: opens 余分2, which is not in the specification",
        "storage layouts: no texts for u.md#1",
      ].join("\n"),
    );
  });

  it("leaves out a table that cannot be drawn when undrawn lists it with a reason, and a group without a table that can be drawn", () => {
    // GIVEN: input(TableGroup[])
    const withUnread: TableGroup[] = [
      ...groups,
      { part: "redo", tables: [], unread: [{ id: "r.md#1", title: "ブロック 0", reason: "欄が足りない" }] },
    ];

    // WHEN
    const result = pageLayouts(withUnread, texts, "storage", { "r.md#1": "欄が足りないため" });

    // THEN
    expect(result.map((group) => group.part)).toEqual(["ページ", "undo"]);
  });

  it("throws listing all tables that cannot be drawn but are not in undrawn, and all tables in undrawn that can be drawn or are not in the specification", () => {
    // GIVEN: input(TableGroup[])
    const withUnread: TableGroup[] = [
      ...groups,
      { part: "redo", tables: [], unread: [{ id: "r.md#1", title: "ブロック 0", reason: "欄が足りない" }] },
    ];

    // GIVEN: input(Record<string, string>)
    const undrawn: Record<string, string> = { "u.md#1": "読めないため", "z.md#1": "ないため" };

    // WHEN
    // THEN
    expect(() => pageLayouts(withUnread, texts, "storage", undrawn)).toThrow(
      [
        "the texts do not match the specification:",
        "storage undrawn: r.md#1 cannot be drawn (欄が足りない), but is not listed",
        "storage undrawn: u.md#1 can be drawn, remove it",
        "storage undrawn: z.md#1 is not in the specification",
      ].join("\n"),
    );
  });

  it("does not choose the table to open by name when two tables have the same name", () => {
    // GIVEN: input(TableGroup[])
    const twice: TableGroup[] = [
      ...groups,
      { tables: [{ id: "v.md#1", title: "segment header", fields: [] }], unread: [] },
    ];

    // WHEN
    const result = pageLayouts(twice, generatedTableTexts(twice), "storage");

    // THEN
    expect(result[0]?.tables[0]?.fields[1]?.opens).toBeUndefined();
  });
});

describe("withTablePages", () => {
  const table = (id: string, opens?: string): LayoutTable => ({
    id,
    title: id,
    fields: [{ name: "欄", size: "4", meaning: "", ...(opens === undefined ? {} : { opens }) }],
  });

  it("gives a field that opens a table of another page the path of that page, and leaves a field opening its own page's table", () => {
    // GIVEN: input({ path, layouts }[])
    const pages = [
      { path: "/storage/btree", layouts: [{ tables: [table("b.md#1", "p.md#6"), table("b.md#2", "b.md#1")] }] },
      { path: "/storage/page", layouts: [{ tables: [table("p.md#6")] }] },
      { path: "/" },
    ];

    // WHEN
    const result = withTablePages(pages);

    // THEN
    const [first, second] = result[0]?.layouts?.[0]?.tables ?? [];
    expect(first?.fields[0]).toEqual({
      name: "欄",
      size: "4",
      meaning: "",
      opens: "p.md#6",
      opensPage: "/storage/page",
    });
    expect(second?.fields[0]).toEqual({ name: "欄", size: "4", meaning: "", opens: "b.md#1" });
    expect(result.slice(1)).toEqual(pages.slice(1));
  });

  it("throws listing every field that opens a table no page has", () => {
    // GIVEN: input({ path, layouts }[])
    const pages = [
      { path: "/storage/btree", layouts: [{ tables: [table("b.md#1", "x.md#1")] }] },
      { path: "/storage/undo", layouts: [{ tables: [table("u.md#1", "y.md#2")] }] },
    ];

    // WHEN
    // THEN
    expect(() => withTablePages(pages)).toThrow(
      [
        "the byte tables open tables that no page has:",
        "/storage/btree b.md#1: 欄 opens x.md#1, which no page has",
        "/storage/undo u.md#1: 欄 opens y.md#2, which no page has",
      ].join("\n"),
    );
  });
});
