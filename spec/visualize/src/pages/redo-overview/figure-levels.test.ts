import { describe, expect, it } from "vite-plus/test";
import { parseHash } from "../../route/route";
import type { Figure } from "./figure";
import { figureLevels, placeHref, placeOf } from "./figure-levels";

const figureOf = (opens?: string): Figure => ({
  label: "",
  boxes: [{ x: 100, y: 100, width: 200, height: 100, opens }],
  lines: [],
  texts: [],
});

const map = figureLevels(
  {
    "": { title: "whole", figure: figureOf("outer") },
    outer: { title: "outer", figure: figureOf("inner") },
    "outer/inner": { title: "inner", figure: figureOf() },
  },
  { width: 1000, height: 560 },
);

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

describe("figureLevels", () => {
  it.each([
    { hash: "#/page", reached: [] },
    { hash: "#/page?at=outer", reached: ["outer"] },
    { hash: "#/page?at=outer/inner", reached: ["outer", "inner"] },
    { hash: "#/page?at=outer/none", reached: ["outer"] },
    { hash: "#/page?at=none", reached: [] },
  ])("goes from $hash as far as $reached", ({ hash, reached }) => {
    // WHEN
    const place = map.reached(hash);

    // THEN
    expect(place).toEqual(reached);
  });

  it("has the panel of the place that an address names", () => {
    // WHEN
    const panel = map.panelOf("#/page?at=outer/inner");

    // THEN
    expect(panel?.place).toEqual(["outer", "inner"]);
  });
});
