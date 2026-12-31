import { describe, expect, it } from "vite-plus/test";
import { type Box, fit } from "../../map/view";
import { parseHash } from "../../route/route";
import { fitPanel, PANEL } from "../overview/map/nest";
import {
  blockBoxes,
  blockName,
  blockOfName,
  CLEANER_BOX,
  LIST_BOXES,
  LISTS,
  panelAt,
  panels,
  placeHref,
  placeOf,
  pool,
  titleOf,
  world,
} from "./levels";

const port = { width: 1400, height: 776 };

const places: string[][] = [
  ["pool"],
  ...LISTS.map((list) => ["pool", list]),
  ...pool.lru.map((id) => ["pool", "lru", blockName(id)]),
  ...pool.free.map((id) => ["pool", "free", blockName(id)]),
  ["pool", "page-count"],
  ["doublewrite"],
];

describe("pool", () => {
  it("has blocks in every list, and more than one in the flush list", () => {
    // THEN
    expect(pool.lru.length).toBeGreaterThan(1);
    expect(pool.free.length).toBeGreaterThan(0);
    expect(pool.flush.length).toBeGreaterThan(1);
  });
});

describe("LIST_BOXES", () => {
  it("keeps the lists and the page cleaner inside the panel, clear of one another", () => {
    // GIVEN
    const boxes = [...LISTS.map((list) => LIST_BOXES[list]), CLEANER_BOX];
    const isApart = (one: Box, other: Box) =>
      one.x + one.width <= other.x ||
      other.x + other.width <= one.x ||
      one.y + one.height <= other.y ||
      other.y + other.height <= one.y;

    // THEN
    boxes.forEach((box, at) => {
      expect(box.x).toBeGreaterThanOrEqual(0);
      expect(box.x + box.width).toBeLessThanOrEqual(PANEL.width);
      expect(box.y + box.height).toBeLessThanOrEqual(PANEL.height);
      expect(boxes.slice(at + 1).filter((other) => !isApart(box, other))).toEqual([]);
    });
  });

  it("has the two lists that share the blocks side by side", () => {
    // THEN
    expect(LIST_BOXES.free.y).toBe(LIST_BOXES.lru.y);
    expect(LIST_BOXES.free.height).toBe(LIST_BOXES.lru.height);
  });
});

describe("blockBoxes", () => {
  it.each(["lru", "free"] as const)("has the blocks of the %s list in its order, inside the panel", (list) => {
    // WHEN
    const boxes = blockBoxes(list);

    // THEN
    expect(boxes.map(({ id }) => id)).toEqual(pool[list]);
    boxes.forEach(({ box }) => {
      expect(box.x).toBeGreaterThanOrEqual(0);
      expect(box.x + box.width).toBeLessThanOrEqual(PANEL.width);
      expect(box.y).toBeGreaterThan(0);
      expect(box.y + box.height).toBeLessThanOrEqual(PANEL.height);
    });
  });

  it.each(["table", "flush"] as const)("opens no block in the %s", (list) => {
    // WHEN
    const boxes = blockBoxes(list);

    // THEN
    expect(boxes).toEqual([]);
  });
});

describe("panelAt", () => {
  it.each(places.map((place) => ({ name: place.join("/"), place })))("finds $name", ({ place }) => {
    // WHEN
    const panel = panelAt(place);

    // THEN
    expect(panel?.place).toEqual(place);
  });

  it.each([
    { place: ["pool", "none"], reached: ["pool"] },
    { place: ["pool", "flush", "block-3"], reached: ["pool", "flush"] },
    { place: ["pool", "lru", "block-99"], reached: ["pool", "lru"] },
    { place: ["doublewrite", "lru"], reached: ["doublewrite"] },
  ])("stops at $reached for $place", ({ place, reached }) => {
    // WHEN
    const panel = panelAt(place);

    // THEN
    expect(panel?.place).toEqual(reached);
  });

  it("finds nothing for the whole picture", () => {
    // WHEN
    const panel = panelAt([]);

    // THEN
    expect(panel).toBeUndefined();
  });
});

describe("panels", () => {
  it("shows no panel while the whole picture fits the window", () => {
    // GIVEN
    const view = fit(world, port);

    // WHEN
    const shown = panels.shownPanels(view, port);

    // THEN
    expect(shown).toEqual([]);
  });

  it.each(places.map((place) => ({ name: place.join("/"), place })))(
    "shows $name in full, in the middle, when the map flies there",
    ({ place }) => {
      // GIVEN
      const panel = panelAt(place);
      if (panel === undefined) throw new Error("no panel");
      const view = fitPanel(panel, port);

      // WHEN
      const shown = panels.shownPanels(view, port);

      // THEN
      expect(panels.panelInMiddle(shown, view)?.place).toEqual(place);
    },
  );
});

describe("placeOf", () => {
  it("reads the place back from the address made for it", () => {
    // GIVEN
    const route = parseHash("#/buffer-overview");
    const place = ["pool", "lru", "block-3"];

    // WHEN
    const read = placeOf(parseHash(placeHref(route, place)));

    // THEN
    expect(read).toEqual(place);
  });

  it("reads the whole picture from an address without a place", () => {
    // GIVEN
    const route = parseHash("#/buffer-overview?at=pool");

    // WHEN
    const read = placeOf(parseHash(placeHref(route)));

    // THEN
    expect(read).toEqual([]);
  });
});

describe("blockOfName", () => {
  it.each([
    { name: "block-3", expected: 3 },
    { name: "block-10", expected: 10 },
    { name: "lru", expected: undefined },
    { name: "block-x", expected: undefined },
  ])("reads $expected from $name", ({ name, expected }) => {
    // WHEN
    const block = blockOfName(name);

    // THEN
    expect(block).toBe(expected);
  });
});

describe("titleOf", () => {
  it.each([
    { place: ["pool"], expected: "バッファプール" },
    { place: ["pool", "table"], expected: "ページテーブル" },
    { place: ["pool", "lru"], expected: "LRU リスト" },
    { place: ["pool", "free"], expected: "フリーリスト" },
    { place: ["pool", "flush"], expected: "フラッシュリスト" },
    { place: ["pool", "lru", "block-3"], expected: "ブロック 3" },
    { place: ["doublewrite"], expected: "ダブルライトファイル" },
    { place: ["pool", "page-count"], expected: "インデックスごとのページ数" },
  ])("names $place $expected", ({ place, expected }) => {
    // WHEN
    const title = titleOf(place);

    // THEN
    expect(title).toBe(expected);
  });
});
