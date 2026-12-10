import { describe, expect, it } from "vite-plus/test";
import type { PageCompare } from "../site/compare.ts";
import type { SitePage } from "../site/pages.ts";
import { afterMismatch, drawingIds } from "./page-drawing-ids.ts";

const compare: PageCompare = {
  id: "m/a.md#比較 (compare)",
  section: "m/a.md#比較",
  at: 2,
  columns: ["MySQL の仕様", "MineSQL の仕様"],
  rows: [{ left: [{ kind: "drawing", id: "m/held.md" }], right: [] }],
  texts: [],
};

const page: SitePage = {
  path: "/m",
  viewId: "m",
  title: "M",
  flows: [
    {
      flows: [{ id: "m/a.md#処理の流れ", title: "", at: 0, source: "", vertices: [], arrows: [] }],
      trees: [
        { id: "m/held.md", title: "", at: 1, roots: [] },
        { id: "m/t.md", title: "木", at: 3, roots: [] },
      ],
      compares: [compare],
    },
  ],
  classes: [{ id: "m/c.md", title: "クラス", source: "", after: "m", classes: [] }],
};

describe("drawingIds", () => {
  it("gives the page's diagram, the drawings of its flows and its class diagrams with their kinds", () => {
    // WHEN
    const result = drawingIds(page);

    // THEN
    expect(result).toEqual([
      ["m", "view"],
      ["m/a.md#処理の流れ", "flowchart"],
      ["m/held.md", "tree"],
      ["m/t.md", "tree"],
      ["m/c.md", "classDiagram"],
    ]);
  });
});

describe("afterMismatch", () => {
  it("lets a link stand after a drawing of the page's flows and after a class diagram of models/ the page draws", () => {
    // WHEN
    const mismatch = afterMismatch(page);

    // THEN
    expect(mismatch("m/a.md#処理の流れ")).toBeUndefined();
    expect(mismatch("m/t.md")).toBeUndefined();
    expect(mismatch("m/c.md")).toBeUndefined();
  });

  it("says why a link cannot stand after a drawing a cell of a section laid side by side holds, or after no drawing", () => {
    // WHEN
    const mismatch = afterMismatch(page);

    // THEN
    expect(mismatch("m/held.md")).toBe(
      "is drawn in a cell of a section laid side by side, which does not draw the link after it",
    );
    expect(mismatch("m/x.md")).toBe(
      "is not a drawing of the page's flows nor a class diagram of models/ the page draws",
    );
  });

  it("lets a link stand after a section the parts of the relation's texts show under a heading of their own", () => {
    // GIVEN
    const section = { id: "p/x.md#型", anchor: "spec-x-型", heading: "型", blocks: [], letters: [] };
    const relation: SitePage = {
      path: "/p",
      viewId: "p",
      title: "P",
      relation: { ends: ["a", "b"], parts: { anchors: {}, details: { heading: "", sections: [section] } } },
    };

    // WHEN
    const mismatch = afterMismatch(relation);

    // THEN
    expect(mismatch("p/x.md#型")).toBeUndefined();
    expect(mismatch("p/x.md#層")).toBe(
      "is not a drawing of the page's flows nor a class diagram of models/ the page draws nor a section the relation's texts show under a heading",
    );
  });
});
