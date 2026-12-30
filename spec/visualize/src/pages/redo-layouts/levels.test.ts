import { describe, expect, it } from "vite-plus/test";
import { models, REDO } from "../../model/model";
import type { Layout } from "../layouts/layout-model";
import { insides, levelsOf, lowestLayout, type Place } from "./levels";

const model = models[REDO] as unknown as { layouts: Record<string, Layout> };

const BLOCKS = "ログブロックの並び";
const RECORD = `${BLOCKS}/データ部`;

const placeOf = (link: string): Place => {
  const params = new URLSearchParams(link.split("?")[1]);
  return {
    type: params.get("type") ?? undefined,
    open: params.get("open") ?? undefined,
    field: params.get("field") ?? undefined,
  };
};

const lowestOf = (place: Place) => levelsOf(place).at(-1)!;

const cellOf = (place: Place, name: string) => lowestOf(place).cells.find((cell) => cell.name === name);

/** Every place that the links of the bands lead to, from the file alone. */
function allPlaces(): Place[] {
  const found = new Map<string, Place>([["", {}]]);
  for (const [, place] of found) {
    for (const { cells, choices } of levelsOf(place)) {
      for (const link of [...cells, ...choices]) found.set(link.href, placeOf(link.href));
    }
  }
  return [...found.values()];
}

describe("levelsOf", () => {
  it.each([
    [{}, ["redo ログファイル"]],
    [{ open: "ブロック 0" }, ["redo ログファイル", "ファイルヘッダーのブロック 0 の欄"]],
    [{ open: "チェックポイントの欄 (ブロック 3)" }, ["redo ログファイル", "チェックポイントの欄"]],
    [{ open: RECORD }, ["redo ログファイル", "ログブロックの欄", "redo ログレコード"]],
    [
      { open: `${RECORD}/インデックスの情報/行バージョンの情報`, type: "update" },
      ["redo ログファイル", "ログブロックの欄", "redo ログレコード", "インデックスの情報", "行バージョンの情報"],
    ],
    [{ open: `${BLOCKS}/no-such/挿入の中身` }, ["redo ログファイル", "ログブロックの欄"]],
    [{ open: `${RECORD}/更新の中身`, type: "insert" }, ["redo ログファイル", "ログブロックの欄", "redo ログレコード"]],
  ])("opens the bands of %o", (place, expected) => {
    // WHEN
    const levels = levelsOf(place);

    // THEN
    expect(levels.map(({ title }) => title)).toEqual(expected);
  });

  it("reaches every layout of the model from the file alone, except the head of the dynamic metadata", () => {
    // WHEN
    const reached = new Set(allPlaces().map(lowestLayout));

    // THEN
    expect(Object.keys(model.layouts).filter((id) => !reached.has(id))).toEqual(["dynamic-metadata-head"]);
  });

  it("puts the blocks of the file in the order of their numbers", () => {
    // WHEN
    const { cells } = lowestOf({});

    // THEN
    expect(cells.map(({ name, where, size }) => [name, where, size])).toEqual([
      ["ブロック 0", "0 〜 511", "512 バイト"],
      ["チェックポイントの欄 (ブロック 1)", "512 〜 1023", "512 バイト"],
      ["暗号化の情報 (ブロック 2)", "1024 〜 1535", "512 バイト"],
      ["チェックポイントの欄 (ブロック 3)", "1536 〜 2047", "512 バイト"],
      ["ログブロックの並び", "2048 から", "512 × ログブロックの数 バイト"],
    ]);
  });

  it("says in the row of each block for a checkpoint which blocks take turns", () => {
    // WHEN
    const { cells } = lowestOf({});

    // THEN
    const meanings = cells
      .filter(({ name }) => name.startsWith("チェックポイントの欄"))
      .map(({ field }) => field?.meaning);
    expect(meanings).toEqual(["ブロック 1 と 3 に交互に書く", "ブロック 1 と 3 に交互に書く"]);
  });

  it.each([
    [undefined, ["インデックスの情報", "挿入の中身"]],
    ["unknown", ["インデックスの情報", "挿入の中身"]],
    ["update", ["インデックスの情報", "フラグ", "システムカラムの値", "レコードの位置", "更新の中身"]],
  ])("puts the body of the type %s after the head of the record", (type, body) => {
    // WHEN
    const { cells } = lowestOf({ open: RECORD, type });

    // THEN
    expect(cells.map(({ name }) => name)).toEqual(["型", "テーブルスペース ID", "ページ番号", ...body]);
  });

  it("leaves no gap between the cells whose positions are known", () => {
    // WHEN
    const gaps = allPlaces().flatMap((place) =>
      levelsOf(place).flatMap(({ cells }) =>
        cells.slice(1).filter(({ start }, at) => {
          const before = cells[at];
          return start !== undefined && before.start !== undefined && before.start + (before.bits ?? 0) !== start;
        }),
      ),
    );

    // THEN
    expect(gaps).toEqual([]);
  });

  it.each([
    [{ open: "ブロック 0" }, "作成者", "16 〜 47", "32 バイト"],
    [{ open: "ブロック 0" }, "ほかのバイト", "52 〜 507", "456 バイト"],
    [{ open: "チェックポイントの欄 (ブロック 1)" }, "チェックポイントの LSN", "8 〜 15", "8 バイト"],
    [{ open: "チェックポイントの欄 (ブロック 1)" }, "チェックサム", "508 〜 511", "4 バイト"],
    [{ open: BLOCKS }, "データ部", "12 〜 507", "496 バイト"],
    [{ open: RECORD }, "型", "0", "1 バイト"],
    [{ open: RECORD }, "ページ番号", "3 番目の欄", "可変長"],
    [{ open: RECORD, type: "update" }, "レコードの位置", "7 番目の欄", "2 バイト"],
    [{ open: `${RECORD}/インデックスの情報` }, "フィールドの数", "2 〜 3", "2 バイト"],
    [{ open: `${RECORD}/インデックスの情報` }, "ユニークなフィールドの数", "5 番目の欄", "2 バイト"],
    [{ open: `${RECORD}/システムカラムの値`, type: "update" }, "ロールバックポインタ", "2 番目の欄", "7 バイト"],
  ])("in %o, puts %s at %s with the length %s", (place, name, where, size) => {
    // WHEN
    const cell = cellOf(place, name);

    // THEN
    expect(cell).toMatchObject({ where, size });
  });

  it("keeps the condition of a field, and says of a repeated one that it is there for each field", () => {
    // GIVEN
    const insert = { open: `${RECORD}/挿入の中身` };
    const update = { open: `${RECORD}/更新の中身`, type: "update" };

    // WHEN
    const conditional = cellOf(insert, "情報ビット")?.field;
    const repeated = cellOf(update, "値")?.field;

    // THEN
    expect(conditional?.when).toBe("印が 1 のとき");
    expect(repeated).toMatchObject({ meaning: "新しい値。フィールドごとに置く" });
    expect(repeated?.when).toBeUndefined();
    expect(lowestOf(update).notes).toEqual(["「フィールドの番号」から後ろの欄は、フィールドごとに繰り返す"]);
  });

  it.each([
    ["insert", { "67": "レコードの挿入" }],
    ["update", { "70": "その場での更新" }],
  ])("gives the value of the type %s", (type, values) => {
    // WHEN
    const cell = cellOf({ open: RECORD, type }, "型");

    // THEN
    expect(cell?.field?.values).toEqual(values);
  });

  it("offers the two types only at the record", () => {
    // WHEN
    const levels = levelsOf({ open: `${RECORD}/更新の中身`, type: "update" });

    // THEN
    expect(levels.map(({ choices }) => choices.map(({ name, isCurrent }) => [name, isCurrent]))).toEqual([
      [],
      [],
      [
        ["レコードの挿入", false],
        ["その場での更新", true],
      ],
      [],
    ]);
  });
});

describe("insides", () => {
  it("opens a layout only at a field that a band has", () => {
    // GIVEN
    const opened = new Set(allPlaces().flatMap(({ open }) => open?.split("/") ?? []));

    // WHEN
    const missing = Object.values(insides).flatMap((fields) => Object.keys(fields).filter((name) => !opened.has(name)));

    // THEN
    expect(missing).toEqual([]);
  });
});
