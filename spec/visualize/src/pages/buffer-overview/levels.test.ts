import { describe, expect, it } from "vite-plus/test";
import { fit } from "../../map/view";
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
  it("keeps the lists and the page cleaner inside the panel, one below the other", () => {
    // GIVEN
    const boxes = [...LISTS.map((list) => LIST_BOXES[list]), CLEANER_BOX];

    // THEN
    boxes.forEach((box, at) => {
      expect(box.x).toBeGreaterThanOrEqual(0);
      expect(box.x + box.width).toBeLessThanOrEqual(PANEL.width);
      expect(box.y + box.height).toBeLessThanOrEqual(PANEL.height);
      if (at > 0) expect(box.y).toBeGreaterThanOrEqual(boxes[at - 1].y + boxes[at - 1].height);
    });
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
  ])("names $place $expected", ({ place, expected }) => {
    // WHEN
    const title = titleOf(place);

    // THEN
    expect(title).toBe(expected);
  });
});
