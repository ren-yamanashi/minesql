import { describe, expect, it } from "vite-plus/test";
import { pathOf, type Step } from "../place";
import { sampleTree } from "../sample";
import { fitPanel, isTreeShown, limitsOf, panelAt, panelInMiddle, shownPanels } from "./panels";
import { world } from "./scene";
import { fit } from "./view";

const leaf = sampleTree.nodes.filter(({ level }) => level === 0)[1];
const port = { width: 1400, height: 776 };

const header: Step[] = [
  { kind: "record", name: "70" },
  { kind: "layout", name: "record-header" },
];
const places: Step[][] = [
  [],
  [{ kind: "field", name: "ファイルヘッダー" }],
  [{ kind: "layout", name: "page-header" }],
  [{ kind: "field", name: "下端レコード" }],
  [{ kind: "field", name: "下端レコード" }, header[1]],
  [{ kind: "field", name: "上端レコード" }],
  [{ kind: "field", name: "レコードの領域" }],
  [{ kind: "directory", name: "" }],
  header.slice(0, 1),
  header,
];

describe("panelAt", () => {
  it.each(places.map((steps) => ({ name: pathOf(steps) || "the node", steps })))("finds $name", ({ steps }) => {
    // WHEN
    const panel = panelAt(leaf, steps);

    // THEN
    expect(panel?.steps).toEqual(steps);
  });

  it("stops at the last panel that is there", () => {
    // WHEN
    const panel = panelAt(leaf, [header[0], { kind: "record", name: "70" }]);

    // THEN
    expect(panel?.steps).toEqual([header[0]]);
  });
});

describe("shownPanels", () => {
  it("shows no panel while the whole tree is in the window", () => {
    // WHEN
    const shown = shownPanels(fit(world, port), port);

    // THEN
    expect(shown).toEqual([]);
  });

  it.each(places.map((steps) => ({ name: pathOf(steps) || "the node", steps })))(
    "shows in full the panel the map has flown to: $name",
    ({ steps }) => {
      // GIVEN
      const panel = panelAt(leaf, steps);
      const view = panel === undefined ? fit(world, port) : fitPanel(panel, port);

      // WHEN
      const middle = panelInMiddle(shownPanels(view, port), view);

      // THEN
      expect(middle?.steps).toEqual(steps);
    },
  );
});

describe("limitsOf", () => {
  it.each([port, { width: 900, height: 420 }])("lets the reader zoom on from every panel to the next: %o", (window) => {
    // GIVEN
    const views = [undefined, ...[0, 1, 2].map((count) => panelAt(leaf, header.slice(0, count)))].map((panel) =>
      panel === undefined ? fit(world, window) : fitPanel(panel, window),
    );

    // WHEN
    const reaches = views.slice(1).map(({ scale }, at) => limitsOf(views[at], window)[1] >= scale * 0.5);

    // THEN
    expect(reaches).toEqual([true, true, true]);
  });
});

describe("isTreeShown", () => {
  it("leaves out the tree when the window is deep in a node", () => {
    // GIVEN
    const scales = [[], header].map((steps) => {
      const panel = panelAt(leaf, steps);
      return panel === undefined ? fit(world, port) : fitPanel(panel, port);
    });

    // WHEN
    const shown = scales.map(isTreeShown);

    // THEN
    expect(shown).toEqual([true, false]);
  });
});
