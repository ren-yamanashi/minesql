import { describe, expect, it } from "vite-plus/test";
import { models, TABLESPACE } from "../../model/model";
import type { Layout } from "../layouts/layout-model";
import { insides, levelsOf, PAGE_SIZE, pageKinds } from "./levels";

const model = models[TABLESPACE] as unknown as {
  layouts: Record<string, Layout>;
  rules: Record<string, { expression?: string }>;
};

const placeOf = (link: string) => {
  const params = new URLSearchParams(link.split("?")[1]);
  return {
    page: params.get("page") ?? undefined,
    open: params.get("open") ?? undefined,
    field: params.get("field") ?? undefined,
  };
};

const cellOf = (place: Parameters<typeof levelsOf>[0], name: string) =>
  levelsOf(place)
    .at(-1)
    ?.cells.find((cell) => cell.name === name);

/** Every place that the links of the bands lead to, from the page alone. */
function allPlaces(): Parameters<typeof levelsOf>[0][] {
  const found = new Map([["", {}]]);
  for (const [, place] of found) {
    for (const { cells, choices } of levelsOf(place)) {
      for (const link of [...cells, ...choices]) found.set(link.href, placeOf(link.href));
    }
  }
  return [...found.values()];
}

describe("levelsOf", () => {
  it.each([
    [{}, ["ページの配置"]],
    [{ open: "本体" }, ["ページの配置", "先頭のページの本体"]],
    [{ open: "本体", page: "unknown" }, ["ページの配置", "先頭のページの本体"]],
    [{ open: "本体/inode の配列", page: "inode" }, ["ページの配置", "inode ページの本体", "inode の欄"]],
    [{ open: "本体/no-such/フラグ" }, ["ページの配置", "先頭のページの本体"]],
  ])("opens the bands of %o", (place, expected) => {
    // WHEN
    const levels = levelsOf(place);

    // THEN
    expect(levels.map(({ title }) => title)).toEqual(expected);
  });

  it("reaches every layout of the model from the page alone", () => {
    // GIVEN
    const places = allPlaces();

    // WHEN
    const bases = new Set(places.flatMap((place) => levelsOf(place).map(({ title }) => title)));

    // THEN
    const bodies: string[] = Object.values(pageKinds).map(({ layout }) => layout);
    const names = Object.entries(model.layouts).flatMap(([id, { name }]) => (bodies.includes(id) ? [] : [name]));
    expect(names.filter((name) => !bases.has(name))).toEqual([]);
  });

  it("gives every cell the field of the model that stands there", () => {
    // WHEN
    const cells = allPlaces().flatMap((place) => levelsOf(place).flatMap((level) => level.cells));

    // THEN
    expect(cells.filter(({ field, bits }) => field === undefined || bits === undefined)).toEqual([]);
    expect(cellOf({ open: "本体", page: "dictionary" }, "未使用")?.field?.meaning).toBe("0 を書く");
    expect(levelsOf({ open: "本体", page: "dictionary" })[1].cells.map(({ field }) => field?.at)).toEqual(
      model.layouts["dictionary-header"].fields.map(({ at }) => at),
    );
  });

  it("leaves no gap between the cells, except after the last one", () => {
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
    [{}, "本体", "38 〜 16375", "16338 バイト"],
    [{}, "トレーラー", "16376 〜 16383", "8 バイト"],
    [{ open: "本体" }, "FSP ヘッダー", "38 〜 149", "112 バイト"],
    [{ open: "本体" }, "extent 記述子の配列", "150 〜 10389", "40 バイト × 256 個"],
    [{ open: "本体", page: "inode" }, "inode の配列", "50 〜 16369", "192 バイト × 85 個"],
    [{ open: "本体/FSP ヘッダー/FREE リスト" }, "末尾のアドレス", "10 〜 15", "6 バイト"],
    [{ open: "本体/FSP ヘッダー/フラグ" }, "PAGE_SSIZE", "6 〜 9", "4 ビット"],
    [{ open: "本体/FSP ヘッダー/フラグ" }, "SDI", "14", "1 ビット"],
  ])("in %o, puts %s at %s with the length %s", (place, name, where, size) => {
    // WHEN
    const cell = cellOf(place, name);

    // THEN
    expect(cell).toMatchObject({ where, size });
  });
});

describe("insides", () => {
  it("opens a layout only where the model links the two", () => {
    // GIVEN
    const linked = (from: string, to: string) =>
      model.layouts[from].links?.some((link) => link.to === `layouts.${to}`) === true;
    // The FSP header and the array are both in the first page, and only the page of this module puts them in one band
    const pairs = Object.entries(insides)
      .flatMap(([host, fields]) => Object.values(fields).map((child) => [host, child]))
      .filter(([host, child]) => !(host === "descriptor-page" && child === "fsp-header"));

    // WHEN
    const missing = pairs.filter(([host, child]) => !linked(host, child) && !linked(child, host));

    // THEN
    expect(missing).toEqual([]);
  });
});

describe("PAGE_SIZE", () => {
  it("is the size that the model calculates the number of inodes from", () => {
    // WHEN
    const { expression } = model.rules["inodes-per-page"];

    // THEN
    expect(expression).toContain(`(${PAGE_SIZE} `);
  });
});
