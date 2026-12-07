import { describe, expect, it } from "vite-plus/test";
import type { LinkItem, LinkModel } from "../extract/link-model.ts";
import { linkLayout } from "./link-layout.ts";

const items = (...names: string[]): LinkItem[] => names.map((name) => ({ name, items: [] }));
const rowsOf = (model: LinkModel, side: "left" | "right") =>
  linkLayout(model)
    .items.filter((item) => item.side === side)
    .map((item) => item.row);

describe("linkLayout", () => {
  it("puts the two items of each line in one row when the lines keep the order of both sides", () => {
    // GIVEN
    const model: LinkModel = {
      left: { items: items("整数のカラム", "文字列のカラム") },
      right: { items: items("`INT`", "`VARCHAR`") },
      lines: [
        { left: "整数のカラム", right: "`INT`" },
        { left: "文字列のカラム", right: "`VARCHAR`" },
      ],
    };

    // WHEN
    const result = linkLayout(model);

    // THEN
    expect(result.rows).toBe(2);
    expect(result.titleRow).toBeUndefined();
    expect(result.items.map(({ side, row, linked }) => [side, row, linked])).toEqual([
      ["left", 0, true],
      ["left", 1, true],
      ["right", 0, true],
      ["right", 1, true],
    ]);
    expect(result.lines.map((line) => line.row)).toEqual([0, 1]);
  });

  it("leaves rows empty on the side with fewer steps between two lines, below the titles of the sides", () => {
    // GIVEN
    const model: LinkModel = {
      left: {
        title: "MySQL",
        items: items("テーブルの設定", "派生表とビューの解決", "`*` の展開", "GROUP BY", "HAVING", "ORDER BY"),
      },
      right: {
        title: "MineSQL",
        items: items(
          "権限の検査",
          "FROM のテーブルを解決する",
          "名前解決コンテキストを作る",
          "* を展開する",
          "ORDER BY を解決する",
          "解決済みの印を付けて戻る",
        ),
      },
      lines: [
        { left: "`*` の展開", right: "* を展開する" },
        { left: "ORDER BY", right: "ORDER BY を解決する" },
      ],
    };

    // WHEN
    const result = linkLayout(model);

    // THEN
    expect(result.titleRow).toBe(0);
    expect(rowsOf(model, "left")).toEqual([1, 2, 4, 5, 6, 7]);
    expect(rowsOf(model, "right")).toEqual([1, 2, 3, 4, 7, 8]);
    expect(result.lines.map((line) => line.row)).toEqual([4, 7]);
    expect(result.rows).toBe(9);
    expect(result.items.filter((item) => !item.linked).map((item) => item.name)).toEqual([
      "テーブルの設定",
      "派生表とビューの解決",
      "GROUP BY",
      "HAVING",
      "権限の検査",
      "FROM のテーブルを解決する",
      "名前解決コンテキストを作る",
      "解決済みの印を付けて戻る",
    ]);
  });

  it("spans a box over the rows of the items inside it, and runs a line of an item with two lines across rows", () => {
    // GIVEN
    const model: LinkModel = {
      left: {
        items: [
          {
            name: "column_statistics",
            items: [
              { name: "id", items: [] },
              { name: "histogram", detail: "JSON", items: items("種類", "buckets") },
            ],
          },
        ],
      },
      right: {
        items: [
          { name: "column_statistics", items: items("id", "histogram_type") },
          { name: "column_statistics_buckets", items: items("lower_value", "upper_value") },
        ],
      },
      lines: [
        { left: "id", right: "id" },
        { left: "種類", right: "histogram_type" },
        { left: "buckets", right: "lower_value" },
        { left: "buckets", right: "upper_value" },
      ],
    };

    // WHEN
    const result = linkLayout(model);

    // THEN
    expect(result.items.map(({ name, depth, row, lastRow, box }) => [name, depth, row, lastRow, box])).toEqual([
      ["column_statistics", 0, 0, 4, true],
      ["id", 1, 1, 1, false],
      ["histogram", 1, 2, 4, true],
      ["種類", 2, 3, 3, false],
      ["buckets", 2, 4, 4, false],
      ["column_statistics", 0, 0, 3, true],
      ["id", 1, 1, 1, false],
      ["histogram_type", 1, 3, 3, false],
      ["column_statistics_buckets", 0, 4, 6, true],
      ["lower_value", 1, 5, 5, false],
      ["upper_value", 1, 6, 6, false],
    ]);
    expect(result.items[2]?.detail).toBe("JSON");
    expect(result.lines.map((line) => line.row)).toEqual([1, 3, undefined, undefined]);
    expect(result.rows).toBe(7);
  });

  it("runs along rows the most lines that cross none of each other, and the others across rows", () => {
    // GIVEN
    const model: LinkModel = {
      left: { items: items("a", "b", "c") },
      right: { items: items("x", "y", "z") },
      lines: [
        { left: "a", right: "y" },
        { left: "b", right: "x" },
        { left: "c", right: "z" },
      ],
    };

    // WHEN
    const result = linkLayout(model);

    // THEN
    expect(result.lines.map((line) => line.row)).toEqual([1, undefined, 3]);
    expect(rowsOf(model, "left")).toEqual([1, 2, 3]);
    expect(rowsOf(model, "right")).toEqual([0, 1, 3]);
  });
});
