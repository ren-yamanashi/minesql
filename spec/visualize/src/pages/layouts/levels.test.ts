import { describe, expect, it } from "vite-plus/test";
import { layoutModel } from "./layout-model";
import { levelsOf, RECORD_FIELD } from "./levels";
import { ROW_VERSION } from "./view";

const titles = (place: Parameters<typeof levelsOf>[0]) => levelsOf(place).map(({ title }) => title);

const placeOf = (link: string) => {
  const params = new URLSearchParams(link.split("?")[1]);
  return { layout: params.get("layout") ?? undefined, within: params.get("within") ?? undefined };
};

describe("levelsOf", () => {
  it("starts with the page alone", () => {
    // GIVEN
    const place = {};

    // WHEN
    const found = titles(place);

    // THEN
    expect(found).toEqual(["ページの配置"]);
  });

  it.each([
    ["page-header", undefined, ["ページの配置", "ページヘッダーの欄"]],
    ["ファイルヘッダー", undefined, ["ページの配置", "ファイルヘッダーの欄"]],
    ["トレーラー", undefined, ["ページの配置", "トレーラーの欄"]],
    ["before-origin", undefined, ["ページの配置", "レコード"]],
    ["secondary-record", undefined, ["ページの配置", "レコード"]],
    ["record-header", undefined, ["ページの配置", "レコード", "レコードヘッダーの 5 バイト"]],
    ["record-header", "下端レコード", ["ページの配置", "下端レコード", "レコードヘッダーの 5 バイト"]],
    ["length-two-bytes", undefined, ["ページの配置", "レコード", "長さの配列の 2 バイトの長さ"]],
    ["length-two-bytes", "下端レコード", ["ページの配置", "レコード", "長さの配列の 2 バイトの長さ"]],
    ["length-two-bytes", "secondary-record", ["ページの配置", "レコード", "長さの配列の 2 バイトの長さ"]],
    ["unknown", undefined, ["ページの配置"]],
  ])("opens the bands down to %s in %s", (layout, within, expected) => {
    // GIVEN
    const place = { layout, within };

    // WHEN
    const found = titles(place);

    // THEN
    expect(found).toEqual(expected);
  });

  it("has one open cell in every level that has a level below it", () => {
    // GIVEN
    const places = [
      ...Object.keys(layoutModel.layouts).map((layout) => ({ layout })),
      { layout: "record-header", within: "上端レコード" },
      { layout: "record-header", within: "secondary-record" },
    ];

    // WHEN
    const counts = places.map((place) =>
      levelsOf(place).map(({ cells }) => cells.filter(({ inside }) => inside === "open").length),
    );

    // THEN
    for (const count of counts) expect(count).toEqual([...count.slice(1).map(() => 1), 0]);
  });

  it("notes what the model says of a whole layout", () => {
    // GIVEN
    const place = { layout: "page-header" };

    // WHEN
    const notes = levelsOf(place).map((level) => level.notes);

    // THEN
    expect(notes).toEqual([["16 KB のページ"], ["2 バイト以上の値はビッグエンディアン"]]);
  });

  it("shows every field of the model in the lowest band of its layout", () => {
    // GIVEN
    const fields = Object.entries(layoutModel.layouts).flatMap(([layout, { fields }]) =>
      fields.map(({ name }) => ({ layout, field: name })),
    );

    // WHEN
    const missing = fields.filter(
      (place) =>
        !levelsOf(place)
          .at(-1)
          ?.cells.some(({ isSelected }) => isSelected),
    );

    // THEN
    expect(missing).toEqual([]);
  });

  it("goes one level down with every closed cell, and stays on its level with the open one", () => {
    // GIVEN
    const start = { layout: "record-header", within: "secondary-record" };
    const levels = levelsOf(start);

    // WHEN
    const reached = levels.flatMap(({ cells }, depth) =>
      cells
        .filter(({ inside }) => inside !== undefined)
        .map(({ inside, href }) => levelsOf(placeOf(href)).length - 1 - depth - (inside === "closed" ? 1 : 0)),
    );

    // THEN
    expect(reached.length).toBeGreaterThan(0);
    expect(reached.every((difference) => difference === 0)).toBe(true);
  });

  it("puts the origin of a record between its header and its columns, for both kinds of index", () => {
    // GIVEN
    const kinds = ["clustered-record", "secondary-record"];

    // WHEN
    const around = kinds.map((layout) => {
      const { cells, origin = 0 } = levelsOf({ layout })[1];
      return [cells[origin - 1].name, cells[origin].name];
    });

    // THEN
    expect(around).toEqual([
      ["レコードヘッダー", "主キーのカラム"],
      ["レコードヘッダー", "キーのカラム"],
    ]);
  });

  it("has the row version in a record of a clustered index only", () => {
    // GIVEN
    const kinds = ["clustered-record", "secondary-record"];

    // WHEN
    const found = kinds.map((layout) => levelsOf({ layout })[1].cells.some(({ name }) => name === ROW_VERSION));

    // THEN
    expect(found).toEqual([true, false]);
  });

  it("counts the parts of a field from the start of the page, up to the field after it", () => {
    // GIVEN
    const places = [{ layout: "下端レコード" }, { layout: "上端レコード" }];

    // WHEN
    const where = places.map((place) => levelsOf(place)[1].cells.map((cell) => cell.where));

    // THEN
    expect(where).toEqual([
      ["94 〜 98", "99 〜 106"],
      ["107 〜 111", "112 〜 119"],
    ]);
  });

  it("shortens the position of a field inside a byte", () => {
    // GIVEN
    const place = { layout: "record-header" };

    // WHEN
    const where = levelsOf(place)
      .at(-1)
      ?.cells.map((cell) => cell.where);

    // THEN
    expect(where).toEqual([
      "−5 の上位 4 ビット",
      "−5 の下位 4 ビット",
      "−4 〜 −3 の上位 13 ビット",
      "−3 の下位 3 ビット",
      "−2 〜 −1",
    ]);
  });
});

describe("what the levels take for granted about the model", () => {
  it("is that the page has a field for the records", () => {
    // GIVEN
    const { fields } = layoutModel.layouts.page;

    // WHEN
    const found = fields.filter(({ name }) => name === RECORD_FIELD);

    // THEN
    expect(found).toHaveLength(1);
  });

  it("is that only columns have no length", () => {
    // GIVEN
    const fields = Object.values(layoutModel.layouts).flatMap((layout) => layout.fields);

    // WHEN
    const unstated = fields.filter(({ size }) => size === undefined).map(({ name }) => name);

    // THEN
    expect(unstated.filter((name) => !name.endsWith("のカラム"))).toEqual([]);
  });
});
