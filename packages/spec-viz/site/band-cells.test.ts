import { describe, expect, it } from "vite-plus/test";
import type { ByteTable } from "../extract/byte-tables.ts";
import { bandFrame, cellKey, pageBracket } from "./band-cells.ts";

const table: ByteTable = {
  id: "m/a.md#1",
  title: "形式",
  fields: [
    { name: "印", offset: "0", size: "3", meaning: "`$A$`" },
    { name: "本体", offset: "3", size: "可変", meaning: "残り" },
  ],
};

describe("bandFrame", () => {
  it("reads the fields of a byte table as cells, their meanings from the page's texts when it has them", () => {
    // WHEN
    const frame = bandFrame([{ table: "m/a.md#1", name: "帯" }], [], [table], { "m/a.md#1": { 印: "ページの説明" } });

    // THEN
    expect(frame.errors).toEqual([]);
    expect(frame.rows).toEqual([
      {
        name: "帯",
        cells: [
          {
            name: "印",
            size: 3,
            sizeText: "3",
            offset: "0",
            pale: false,
            dashed: false,
            repeat: false,
            text: "ページの説明",
          },
          { name: "本体", sizeText: "可変", offset: "3", pale: false, dashed: false, repeat: false, text: "残り" },
        ],
      },
    ]);
  });

  it("finds a cell by its name, or by its band's name and its name when two bands have it", () => {
    // GIVEN
    const cells = [{ name: "a", size: 1 }];
    const frame = bandFrame(
      [
        { name: "上", cells },
        { name: "下", cells: [...cells, { name: "b", size: 2 }] },
      ],
      [],
      [],
      {},
    );

    // WHEN
    // THEN
    expect(frame.find("b")).toEqual({ row: 1, cell: 1 });
    expect(frame.find("上 > a")).toEqual({ row: 0, cell: 0 });
    expect(frame.find("a")).toBe("a: more than one cell of that name");
    expect(frame.find("中 > a")).toBe("中 > a: 中 is not a band");
    expect(frame.find("c")).toBe("c: no cell of that name");
  });

  it("lists a byte table that is not there, a kind that is not one, and a cell in its band twice", () => {
    // WHEN
    const frame = bandFrame(
      [
        { table: "m/a.md#9" },
        {
          cells: [
            { name: "a", size: 1, kind: "k" },
            { name: "a", size: 1, kind: "z" },
          ],
        },
      ],
      ["k"],
      [table],
      {},
    );

    // THEN
    expect(frame.errors).toEqual([
      "rows 0: m/a.md#9 is not a byte table of the module",
      "rows 1: z is not a kind",
      "rows 1: the cell a is in the band twice",
    ]);
  });
});

describe("pageBracket", () => {
  const frame = bandFrame([{ name: "帯", cells: ["a", "b", "c"].map((name) => ({ name, size: 1 })) }], [], [], {});
  const mark = { side: "above" as const, style: "bracket" as const, label: "区間" };

  it("finds the run of cells or the band of the positions", () => {
    // WHEN
    // THEN
    expect(pageBracket({ ...mark, from: "a", to: "c" }, frame.find, ["帯"])).toEqual({
      ...mark,
      row: 0,
      cells: [0, 2],
    });
    expect(pageBracket({ ...mark, from: "b" }, frame.find, ["帯"])).toEqual({ ...mark, row: 0, cells: [1, 1] });
    expect(pageBracket({ ...mark, row: "帯", at: [0.5, 2] }, frame.find, ["帯"])).toEqual({
      ...mark,
      row: 0,
      at: [0.5, 2],
    });
  });

  it("says why when the cells run backwards, the band is not there or a cell is not", () => {
    // WHEN
    // THEN
    expect(pageBracket({ ...mark, from: "c", to: "a" }, frame.find, ["帯"])).toBe("区間: c is after a");
    expect(pageBracket({ ...mark, row: "線", at: [0, 1] }, frame.find, ["帯"])).toBe("線 is not a band");
    expect(pageBracket({ ...mark, from: "x" }, frame.find, ["帯"])).toBe("x: no cell of that name");
  });
});

describe("cellKey", () => {
  it("keys a cell by its band and its place", () => {
    // WHEN
    // THEN
    expect(cellKey({ row: 1, cell: 4 })).toBe("1 4");
  });
});
