import { describe, expect, it } from "vite-plus/test";
import type { PageCompare } from "./compare.ts";
import type { PageFlowGroup, PageNote } from "./flows.ts";
import { cellNotes, drawsNotes, groupNotedIds, notesErrors, pageNotes, withRelationNotes } from "./noted-drawings.ts";
import type { SitePage } from "./pages.ts";
import { anchorOf } from "./relation-blocks.ts";
import type { ShownSection } from "./relation-content.ts";

const note = (text: string): PageNote => ({ text, children: [] });
const sequence = (id: string) => ({ id, title: "", at: 0, participants: [], boxes: [], nodes: [] });
const shown = (id: string): ShownSection => ({ id, anchor: anchorOf(id), heading: "", blocks: [], letters: [] });
const holding = (id: string): PageCompare => ({
  id: "m/a.md#比べ (compare)",
  section: "m/a.md#比べ",
  at: 0,
  columns: ["MySQL の仕様", "MineSQL の仕様"],
  rows: [{ left: [{ kind: "drawing", id }], right: [] }],
  texts: [],
});
const group: PageFlowGroup = {
  flows: [{ id: "m/a.md#流れ", title: "", at: 0, source: "", vertices: [], arrows: [] }],
  sequences: [sequence("m/s.md")],
  specTables: [
    {
      id: "m/a.md#一覧",
      title: "",
      at: 0,
      tables: [
        { id: "m/a.md#一覧", heading: "", header: [], rows: [] },
        { id: "m/a.md#一覧 2", heading: "", header: [], rows: [] },
      ],
    },
  ],
  compares: [holding("m/s.md")],
};
/** A page of a relation whose parts show a section in their details, a classDiagram among them. */
const relationPage = (own: Partial<SitePage> = {}): SitePage => ({
  path: "/p",
  viewId: "p",
  title: "P",
  relation: {
    ends: ["a", "b"],
    parts: { anchors: {}, details: { heading: "", sections: [shown("p/x.md#規則")] } },
    drawn: [
      ["p/x.md#規則", "sequenceDiagram"],
      ["p/r.md#エラー", "classDiagram"],
    ],
  },
  ...own,
});

describe("groupNotedIds", () => {
  it("names the drawings of the group's lists, the tables shown as written by the first, and those a cell holds", () => {
    // WHEN
    const result = groupNotedIds(group);

    // THEN
    expect(result).toEqual(["m/a.md#流れ", "m/s.md", "m/a.md#一覧", "m/a.md#比べ (compare)"]);
  });
});

describe("drawsNotes", () => {
  it("draws the notes of the drawings of the groups but a part's, and of the class diagrams of models/, held or not", () => {
    // GIVEN
    const page: SitePage = {
      path: "/m",
      viewId: "m",
      title: "M",
      flows: [group, { part: "B+Tree", flows: [], sequences: [sequence("m/b.md")] }],
      mainFlow: { heading: "", restHeading: "", group: { flows: [], sequences: [sequence("m/main.md")] } },
      layouts: [{ tables: [{ id: "m/a.md#1", title: "", fields: [] }] }],
      classes: [
        { id: "m/c.md", title: "", source: "", after: "m", classes: [] },
        { id: "m/s.md", title: "", source: "", after: "m", classes: [] },
      ],
    };

    // WHEN
    const draws = drawsNotes(page);

    // THEN
    const ids = [
      "m/main.md",
      "m/a.md#流れ",
      "m/a.md#一覧",
      "m/c.md",
      "m/s.md",
      "m/a.md#一覧 2",
      "m",
      "m/a.md#1",
      "m/b.md",
    ];
    expect(ids.map(draws)).toEqual([true, true, true, true, true, false, false, false, false]);
  });

  it("draws the notes of a section the relation's parts show under a heading of its own, but not of their drawings", () => {
    // WHEN
    const draws = drawsNotes(relationPage());

    // THEN
    expect(["p/x.md#規則", "p/r.md#エラー", "p/x.md#値"].map(draws)).toEqual([true, false, false]);
  });

  it("draws the notes of the module's further diagrams, but not of its first diagram of the parts", () => {
    // GIVEN
    const page: SitePage = { path: "/m", viewId: "m", title: "M", moreDiagrams: [{ viewId: "m_2", title: "" }] };

    // WHEN
    const draws = drawsNotes(page);

    // THEN
    expect(["m_2", "m"].map(draws)).toEqual([true, false]);
  });
});

describe("notesErrors", () => {
  it("names each key whose notes the page does not draw, with why", () => {
    // GIVEN
    const page = relationPage({
      flows: [{ ...group, specTables: [] }],
      layouts: [{ tables: [{ id: "p/x.md#1", title: "", fields: [] }] }],
    });
    const drawn = new Map([
      ["p", "view"],
      ["m/s.md", "sequenceDiagram"],
      ["p/x.md#1", "table"],
      ["p/x.md#規則", "sequenceDiagram"],
      ["p/r.md#エラー", "classDiagram"],
    ]);
    const keys = ["m/a.md#流れ", "p/x.md#規則", "p/z.md", "m/s.md", "p/r.md#エラー", "p", "p/x.md#1"];

    // WHEN
    const result = notesErrors(page, keys, drawn, "p");

    // THEN
    expect(result).toEqual([
      "p notes: p/z.md is not drawn",
      "p notes: p/r.md#エラー is drawn as a classDiagram by the parts of the relation's texts, which draw no notes below a drawing",
      "p notes: p is drawn as a view with no notes below it",
      "p notes: p/x.md#1 is drawn as a table with no notes below it",
    ]);
  });
});

describe("withRelationNotes", () => {
  it("moves the notes keyed by a section of the relation's parts to the parts, and leaves out a group left with nothing", () => {
    // GIVEN
    const page = relationPage({ flows: [{ flows: [], notes: { "p/x.md#規則": [note("既定は")] } }] });

    // WHEN
    const result = withRelationNotes(page);

    // THEN
    expect(result.flows).toBeUndefined();
    expect(result.relation?.notes).toEqual({ "p/x.md#規則": [note("既定は")] });
  });

  it("keeps the notes keyed by a drawing of a group below it, though a section of the parts has its id too", () => {
    // GIVEN
    const notes = { "p/x.md#規則": [note("既定は")], "m/s.md": [note("補足")], "p/x.md#値": [note("値は")] };
    const page = relationPage({
      flows: [{ flows: [], sequences: [sequence("m/s.md"), sequence("p/x.md#値")], notes }],
      relation: {
        ends: ["a", "b"],
        parts: { anchors: {}, details: { heading: "", sections: [shown("p/x.md#規則"), shown("p/x.md#値")] } },
      },
    });

    // WHEN
    const result = withRelationNotes(page);

    // THEN
    expect(result.flows?.[0]?.notes).toEqual({ "m/s.md": [note("補足")], "p/x.md#値": [note("値は")] });
    expect(result.relation?.notes).toEqual({ "p/x.md#規則": [note("既定は")] });
  });

  it("gives the notes to the parts of the relation a child page shows", () => {
    // GIVEN
    const page: SitePage = {
      path: "/p/a",
      viewId: "p_a",
      title: "A",
      flows: [{ flows: [], sequences: [sequence("m/s.md")], notes: { "p/x.md#値": [note("値は")] } }],
      relationShown: {
        parts: { anchors: {}, journey: { heading: "", map: "", mapView: "", layers: shown("p/x.md#値") } },
      },
    };

    // WHEN
    const result = withRelationNotes(page);

    // THEN
    expect(result.flows).toEqual([{ flows: [], sequences: [sequence("m/s.md")] }]);
    expect(result.relationShown?.notes).toEqual({ "p/x.md#値": [note("値は")] });
  });

  it("keeps the page as it is when no notes are keyed by a section of the relation's parts", () => {
    // GIVEN
    const page = relationPage({ flows: [{ flows: [], sequences: [sequence("m/s.md")], notes: { "m/s.md": [] } }] });

    // WHEN
    const result = withRelationNotes(page);

    // THEN
    expect(result).toBe(page);
  });
});

describe("pageNotes", () => {
  it("gathers the notes of the groups, of the main flow, of the further diagrams and of the relation's parts by their keys", () => {
    // GIVEN
    const page = relationPage({
      flows: [{ flows: [], notes: { "m/s.md": [note("補足")] } }],
      mainFlow: { heading: "", restHeading: "", group: { flows: [], notes: { "m/main.md": [note("流れの補足")] } } },
      moreDiagrams: [
        { viewId: "p_2", title: "", notes: [note("図の補足")] },
        { viewId: "p_3", title: "" },
      ],
    });
    const noted: SitePage = {
      ...page,
      relation: { ends: ["a", "b"], parts: { anchors: {} }, notes: { r: [note("既定は")] } },
    };

    // WHEN
    const result = pageNotes(noted);

    // THEN
    expect(result).toEqual({
      "m/main.md": [note("流れの補足")],
      "m/s.md": [note("補足")],
      p_2: [note("図の補足")],
      r: [note("既定は")],
    });
  });
});

describe("cellNotes", () => {
  it("gives the notes below the drawings of the groups and of the main flow and below the further and class diagrams by their ids", () => {
    // GIVEN
    const page: SitePage = {
      path: "/m",
      viewId: "m",
      title: "M",
      moreDiagrams: [{ viewId: "m_2", title: "", notes: [note("図の補足")] }],
      flows: [{ ...group, notes: { "m/s.md": [note("補足")] } }],
      mainFlow: { heading: "", restHeading: "", group: { flows: [], notes: { "m/main.md": [note("流れの補足")] } } },
      classes: [
        { id: "m/c.md", title: "", source: "", after: "m", classes: [], notes: [note("クラスの補足")] },
        { id: "m/d.md", title: "", source: "", after: "m", classes: [] },
      ],
    };

    // WHEN
    const result = cellNotes(page);

    // THEN
    expect([...result]).toEqual([
      ["m/main.md", [note("流れの補足")]],
      ["m/s.md", [note("補足")]],
      ["m_2", [note("図の補足")]],
      ["m/c.md", [note("クラスの補足")]],
    ]);
  });
});
