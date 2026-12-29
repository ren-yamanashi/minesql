import { describe, expect, it } from "vite-plus/test";
import { type Box, fit, type Size } from "../../map/view";
import { parseHash } from "../../route/route";
import { fitPanel, PANEL } from "../overview/map/nest";
import type { FigureText } from "./figure";
import { levelOf, levels, panelAt, panels, placeHref, placeOf, size, world } from "./levels";
import { partTexts } from "./parts";

const port = { width: 1400, height: 776 };

const places = Object.keys(levels)
  .filter((name) => name !== "")
  .map((name) => ({ name, place: name.split("/") }));

const everyLevel = Object.entries(levels).map(([name, { title, figure }]) => ({
  name,
  title,
  figure,
  page: name === "" ? size : PANEL,
}));

const isInside = ({ x, y, width, height }: Box, page: Size): boolean =>
  x >= 0 && y >= 0 && x + width <= page.width && y + height <= page.height;

const isApart = (one: Box, other: Box): boolean =>
  one.x + one.width <= other.x ||
  other.x + other.width <= one.x ||
  one.y + one.height <= other.y ||
  other.y + other.height <= one.y;

const holds = (outer: Box, inner: Box): boolean =>
  inner.x >= outer.x &&
  inner.y >= outer.y &&
  inner.x + inner.width <= outer.x + outer.width &&
  inner.y + inner.height <= outer.y + outer.height;

/** About how wide a text is drawn at 13 pixels, where a Japanese letter is as wide as it is high. */
const widthOf = (text: string): number =>
  [...text].reduce((sum, letter) => sum + ((letter.codePointAt(0) ?? 0) < 0x2000 ? 7.5 : 13), 0);

function boxOf({ x, y, text, anchor = "start" }: FigureText): Box {
  const width = widthOf(text);
  const left = { start: x, middle: x - width / 2, end: x - width }[anchor];
  return { x: left, y: y - 11, width, height: 14 };
}

/** Points along a path of straight lines, close enough for none to skip a text. */
function pointsOf(path: string): Box[] {
  const points: Box[] = [];
  let [x, y] = [0, 0];
  for (const [, command, numbers] of path.matchAll(/([MLHV])([^MLHV]+)/g)) {
    const [first, second = 0] = numbers.trim().split(" ").map(Number);
    const to = { M: [first, second], L: [first, second], H: [first, y], V: [x, first] }[command] ?? [];
    const steps = command === "M" ? 0 : Math.ceil(Math.hypot(to[0] - x, to[1] - y) / 2);
    for (let at = 1; at <= steps; at += 1)
      points.push({ x: x + ((to[0] - x) * at) / steps, y: y + ((to[1] - y) * at) / steps, width: 0, height: 0 });
    [x, y] = to;
  }
  return points;
}

describe.each(everyLevel)("the picture of the place '$name'", ({ title, figure, page }) => {
  const parts = figure.boxes.filter(({ kind }) => kind !== "area");
  const areas = figure.boxes.filter(({ kind }) => kind === "area");

  it("has a text for its title and for every name in it", () => {
    // GIVEN
    const names = [title, ...figure.boxes.flatMap(({ name }) => (name === undefined ? [] : [name]))];

    // WHEN
    const unknown = names.filter((name) => name !== "全体" && partTexts[name] === undefined);

    // THEN
    expect(unknown).toEqual([]);
  });

  it("keeps the boxes and the texts inside it", () => {
    // GIVEN
    const boxes = [...figure.boxes, ...figure.texts.map(boxOf)];

    // WHEN
    const outside = boxes.filter((box) => !isInside(box, page));

    // THEN
    expect(outside).toEqual([]);
  });

  it("keeps the boxes clear of one another, except an area and what is in it", () => {
    // WHEN
    const overlaps = [
      ...parts.flatMap((box, at) => parts.slice(at + 1).filter((other) => !isApart(box, other))),
      ...areas.flatMap((area) =>
        figure.boxes.filter((box) => !isApart(area, box) && !holds(area, box) && !holds(box, area)),
      ),
    ];

    // THEN
    expect(overlaps).toEqual([]);
  });

  it("keeps the texts clear of the boxes and of one another", () => {
    // GIVEN
    const texts = figure.texts.map((text) => ({ text: text.text, box: boxOf(text) }));

    // WHEN
    const overlaps = texts.flatMap(({ text, box }, at) => [
      ...parts.filter((part) => !isApart(box, part)).map((part) => [text, part.name ?? part.lines]),
      ...texts
        .slice(at + 1)
        .filter((other) => !isApart(box, other.box))
        .map((other) => [text, other.text]),
    ]);

    // THEN
    expect(overlaps).toEqual([]);
  });

  it("keeps the lines clear of the texts and out of the boxes", () => {
    // GIVEN
    const texts = figure.texts.map((text) => ({ name: text.text, box: boxOf(text) }));
    const boxes = parts.map(({ x, y, width, height, name, lines }) => ({
      name: name ?? lines?.join(),
      // A line may touch the edge of a box
      box: { x: x + 1, y: y + 1, width: width - 2, height: height - 2 },
    }));

    // WHEN
    const crossed = figure.lines.flatMap(({ path }) =>
      [...texts, ...boxes]
        .filter(({ box }) => pointsOf(path).some((point) => !isApart(point, box)))
        .map(({ name }) => [path, name]),
    );

    // THEN
    expect(crossed).toEqual([]);
  });

  it("has every line of a box as narrow as the box", () => {
    // WHEN
    const wide = figure.boxes.flatMap(({ width, name = "", lines = [] }) => [
      ...lines.filter((line) => widthOf(line) > width),
      // The name is larger, and has a mark after it
      ...(widthOf(name) * (14 / 13) + 22 > width && name !== "" ? [name] : []),
    ]);

    // THEN
    expect(wide).toEqual([]);
  });
});

describe("partTexts", () => {
  it("has no text that no picture uses", () => {
    // GIVEN
    const used = everyLevel.flatMap(({ title, figure }) => [title, ...figure.boxes.map(({ name }) => name)]);

    // WHEN
    const unused = Object.keys(partTexts).filter((name) => !used.includes(name));

    // THEN
    expect(unused).toEqual([]);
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

  it.each(places)("shows $name in full, in the middle, when the map flies there", ({ place }) => {
    // GIVEN
    const panel = panelAt(place);
    if (panel === undefined) throw new Error("no panel");
    const view = fitPanel(panel, port);

    // WHEN
    const shown = panels.shownPanels(view, port);

    // THEN
    expect(panels.panelInMiddle(shown, view)?.place).toEqual(place);
  });
});

describe("panelAt", () => {
  it.each([
    { place: ["none"], reached: undefined },
    { place: ["buffer", "none"], reached: ["buffer"] },
    { place: ["files", "file", "none"], reached: ["files", "file"] },
  ])("stops at $reached for $place", ({ place, reached }) => {
    // WHEN
    const panel = panelAt(place);

    // THEN
    expect(panel?.place).toEqual(reached);
  });
});

describe("placeOf", () => {
  it.each([{ place: ["files", "file", "block"] }, { place: [] }])(
    "reads $place back from the address made for it",
    ({ place }) => {
      // GIVEN
      const route = parseHash("#/redo-overview?at=buffer");

      // WHEN
      const read = placeOf(parseHash(placeHref(route, place)));

      // THEN
      expect(read).toEqual(place);
    },
  );
});

describe("levelOf", () => {
  it("names the place that a box opens after the box", () => {
    // WHEN
    const others = places.filter(({ place }) => {
      const box = levelOf(place.slice(0, -1)).figure.boxes.find(({ opens }) => opens === place.at(-1));
      return box?.name !== levelOf(place).title;
    });

    // THEN: a file is opened by its own name
    expect(others.map(({ name }) => name)).toEqual(["files/file"]);
  });
});
