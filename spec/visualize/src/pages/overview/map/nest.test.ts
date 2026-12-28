import { describe, expect, it } from "vite-plus/test";
import { fit } from "../../../map/view";
import { fitPanel, isWholeShown, nest, type Opening, PANEL } from "./nest";

type At = { name: string };

const world = { x: 0, y: 0, width: 1000, height: 600 };
const port = { width: 1400, height: 776 };

/** A picture with two boxes, the first of which has two boxes inside, the first of which has one more. */
const inside: Record<string, Opening<At>[]> = {
  a: [
    { at: { name: "a/1" }, box: { x: 100, y: 100, width: 300, height: 200 } },
    { at: { name: "a/2" }, box: { x: 600, y: 100, width: 300, height: 200 } },
  ],
  "a/1": [{ at: { name: "a/1/x" }, box: { x: 200, y: 300, width: 224, height: 152 } }],
};

const panels = nest<At>({
  world,
  roots: [
    { at: { name: "a" }, box: { x: 100, y: 100, width: 280, height: 190 } },
    { at: { name: "b" }, box: { x: 600, y: 100, width: 280, height: 190 } },
  ],
  openingsOf: ({ name }) => inside[name] ?? [],
  keyOf: ({ name }) => name,
});

const find = (...way: string[]) => {
  const panel = panels.panelAt(way);
  if (panel === undefined) throw new Error(`no panel at ${way.join(" > ")}`);
  return panel;
};

describe("panelAt", () => {
  it("lays a panel in the middle of the box that opens it, at the shape of every panel", () => {
    // WHEN
    const { cover, inside: panel } = find("a");

    // THEN
    expect(cover).toEqual({ x: 100, y: 100, width: 280, height: 190 });
    expect(panel.width / panel.height).toBeCloseTo(PANEL.width / PANEL.height);
    expect(panel.x + panel.width / 2).toBeCloseTo(240);
    expect(panel.y + panel.height / 2).toBeCloseTo(195);
  });

  it("lays a panel of a panel in the units of the outer one", () => {
    // GIVEN
    const outer = find("a").inside;
    const scale = outer.width / PANEL.width;

    // WHEN
    const { cover } = find("a", "a/2");

    // THEN
    expect(cover.x).toBeCloseTo(outer.x + 600 * scale);
    expect(cover.y).toBeCloseTo(outer.y + 100 * scale);
    expect(cover.width).toBeCloseTo(300 * scale);
  });

  it("stops at the last panel that is there", () => {
    // WHEN
    const panel = panels.panelAt(["a", "a/1", "a/1/none"]);

    // THEN
    expect(panel?.name).toBe("a/1");
  });

  it("finds nothing for a way that starts outside the picture", () => {
    // WHEN
    const panel = panels.panelAt(["none"]);

    // THEN
    expect(panel).toBeUndefined();
  });
});

describe("shownPanels", () => {
  it("shows no panel while the whole picture fits the window", () => {
    // GIVEN
    const view = fit(world, port);

    // WHEN
    const shown = panels.shownPanels(view, port);

    // THEN
    expect(shown).toEqual([]);
    expect(isWholeShown(view)).toBe(true);
  });

  it.each([["a"], ["a", "a/1"], ["a", "a/1", "a/1/x"], ["b"]])(
    "shows the panel at %s in full when it fills the window",
    (...way) => {
      // GIVEN
      const panel = find(...way);
      const view = fitPanel(panel, port);

      // WHEN
      const shown = panels.shownPanels(view, port);

      // THEN
      expect(shown.find(({ name }) => name === panel.name)?.detail).toBe(1);
      expect(panels.panelInMiddle(shown, view)?.name).toBe(panel.name);
    },
  );

  it("leaves out a panel that is out of the window", () => {
    // GIVEN
    const view = fitPanel(find("a"), port);

    // WHEN
    const shown = panels.shownPanels(view, port);

    // THEN
    expect(shown.map(({ name }) => name)).not.toContain("b");
  });
});

describe("limitsOf", () => {
  it("lets the reader zoom from below the whole picture to well into the panel in sight", () => {
    // GIVEN
    const whole = fit(world, port).scale;
    const view = fitPanel(find("a", "a/1"), port);

    // WHEN
    const [least, most] = panels.limitsOf(view, port);

    // THEN
    expect(least).toBeLessThan(whole);
    expect(most).toBeGreaterThan(view.scale);
  });
});

describe("isWithin", () => {
  it.each([
    { panel: ["a", "a/1"], other: ["a"], expected: true },
    { panel: ["a"], other: ["a"], expected: true },
    { panel: ["a"], other: ["a", "a/1"], expected: false },
    { panel: ["a", "a/1"], other: ["a", "a/2"], expected: false },
    { panel: ["b"], other: ["a"], expected: false },
  ])("is $expected for $panel in $other", ({ panel, other, expected }) => {
    // WHEN
    const isWithin = panels.isWithin(find(...panel), find(...other));

    // THEN
    expect(isWithin).toBe(expected);
  });
});
