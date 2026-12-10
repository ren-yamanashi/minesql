import { describe, expect, it } from "vite-plus/test";
import type { PageBand } from "./bands.ts";
import type { PageChoiceTable } from "./choices.ts";
import type { PageFlowGroup, PageNote } from "./flows.ts";
import type { PageLinks } from "./links.ts";
import type { PageMatrix } from "./model-tables.ts";
import type { PageClassDiagram } from "./models.ts";
import type { SitePage } from "./pages.ts";
import type { PageStateDiagram } from "./states.ts";
import { groupWithoutHidden, withoutHidden } from "./support-hiding.ts";
import type { PageTree, PageTreeNode } from "./trees.ts";

const hidden = new Set(["MySQL では x", "MySQL では y"]);
const note = (text: string, children: PageNote[] = []): PageNote => ({ text, children });
const treeNode = (id: string, description: string[]): PageTreeNode => ({
  id,
  lines: [id],
  tags: [],
  faded: false,
  description,
  children: [],
});

const group: PageFlowGroup = {
  flows: [],
  notes: {
    a: [note("残す", [note("MySQL では x")]), note("MySQL では y", [note("下も消える")])],
    b: [note("MySQL では x")],
  },
  choices: [
    { id: "t", intro: "MySQL では x" },
    { id: "u", intro: "残す" },
  ] as PageChoiceTable[],
  bands: [{ id: "band", above: [note("MySQL では y"), note("残す")] }] as PageBand[],
  trees: [
    {
      id: "tree",
      title: "木",
      at: 1,
      roots: [
        {
          ...treeNode("r", ["残す", "MySQL では x"]),
          children: [treeNode("c", ["MySQL では y"])],
        },
      ],
    },
  ] satisfies PageTree[],
  matrices: [
    {
      id: "matrix",
      title: "表",
      at: 1,
      heads: [],
      groups: [],
      rows: [
        { heads: ["1"], values: [], mark: ["MySQL では x", "下も消える"] },
        { heads: ["2"], values: [], mark: ["残す", "MySQL では y"] },
      ],
    },
  ] satisfies PageMatrix[],
  links: [
    {
      id: "links",
      lines: [
        { left: "l", right: "r", label: "MySQL では x" },
        { left: "l", right: "s", label: "残す" },
      ],
    },
  ] as PageLinks[],
  states: [
    { id: "s", events: { title: "出来事", items: ["残す", "MySQL では y"] } },
    { id: "t", events: { title: "出来事", items: ["MySQL では y"] } },
    { id: "u", events: { title: "MySQL では x", items: ["残す"] } },
  ] as PageStateDiagram[],
};

describe("groupWithoutHidden", () => {
  it("leaves out the hidden texts beside the drawings, a note, an item above a band and a mark with the items nested in it", () => {
    // WHEN
    const result = groupWithoutHidden(group, hidden);

    // THEN
    expect(result.notes).toEqual({ a: [note("残す")] });
    expect(result.choices?.map((table) => table.intro)).toEqual([undefined, "残す"]);
    expect(result.bands?.[0]?.above).toEqual([note("残す")]);
    expect(result.trees?.[0]?.roots).toEqual([{ ...treeNode("r", ["残す"]), children: [treeNode("c", [])] }]);
    expect(result.matrices?.[0]?.rows.map((row) => row.mark)).toEqual([undefined, ["残す"]]);
    expect(result.links?.[0]?.lines).toEqual([
      { left: "l", right: "r" },
      { left: "l", right: "s", label: "残す" },
    ]);
    expect(result.states?.map((state) => state.events)).toEqual([
      { title: "出来事", items: ["残す"] },
      undefined,
      undefined,
    ]);
  });

  it("keeps a heading among the notes a heading, and leaves out a hidden one", () => {
    // GIVEN
    const notes = [
      { text: "例", children: [], heading: true as const },
      { text: "MySQL では x", children: [], heading: true as const },
      note("残す"),
    ];

    // WHEN
    const result = groupWithoutHidden({ flows: [], notes: { a: notes } }, hidden);

    // THEN
    expect(result.notes).toEqual({ a: [{ text: "例", children: [], heading: true }, note("残す")] });
  });

  it("drops the notes when none is left", () => {
    // WHEN
    const result = groupWithoutHidden({ flows: [], notes: { b: [note("MySQL では x")] } }, hidden);

    // THEN
    expect(result).toEqual({ flows: [] });
  });
});

describe("withoutHidden", () => {
  it("leaves out the hidden texts of the groups, the main flow and the descriptions of the classes", () => {
    // GIVEN
    const classes = [
      { id: "c", classes: [{ name: "A", description: ["MySQL では y", "残す"] }] },
    ] as PageClassDiagram[];
    const page: SitePage = {
      path: "/m",
      viewId: "m",
      title: "M",
      flows: [{ flows: [], notes: { b: [note("MySQL では x")] } }],
      mainFlow: { heading: "h", restHeading: "r", group: { flows: [], notes: { a: [note("MySQL では y")] } } },
      classes,
    };

    // WHEN
    const result = withoutHidden(page, hidden);

    // THEN
    expect(result.flows).toEqual([{ flows: [] }]);
    expect(result.mainFlow?.group).toEqual({ flows: [] });
    expect(result.classes?.[0]?.classes[0]?.description).toEqual(["残す"]);
  });

  it("leaves out the hidden notes below a class diagram, and the notes when none is left", () => {
    // GIVEN
    const classes = [
      { id: "c", classes: [], notes: [note("MySQL では y"), note("残す")] },
      { id: "d", classes: [], notes: [note("MySQL では x")] },
    ] as unknown as PageClassDiagram[];
    const page: SitePage = { path: "/m", viewId: "m", title: "M", classes };

    // WHEN
    const result = withoutHidden(page, hidden);

    // THEN
    expect(result.classes).toEqual([
      { id: "c", classes: [], notes: [note("残す")] },
      { id: "d", classes: [] },
    ]);
  });

  it("leaves out the hidden notes below a further diagram, and the notes when none is left", () => {
    // GIVEN
    const page: SitePage = {
      path: "/m",
      viewId: "m",
      title: "M",
      moreDiagrams: [
        { viewId: "m_2", title: "図", notes: [note("残す", [note("MySQL では x")])] },
        { viewId: "m_3", title: "図", notes: [note("MySQL では y")] },
      ],
    };

    // WHEN
    const result = withoutHidden(page, hidden);

    // THEN
    expect(result.moreDiagrams).toEqual([
      { viewId: "m_2", title: "図", notes: [note("残す")] },
      { viewId: "m_3", title: "図" },
    ]);
  });

  it("leaves out the hidden notes at the end of the sections of the relation's parts, and a section's notes when none is left", () => {
    // GIVEN
    const page: SitePage = {
      path: "/p",
      viewId: "p",
      title: "P",
      relation: {
        ends: ["a", "b"],
        parts: { anchors: {} },
        notes: { "p/x.md#規則": [note("残す", [note("MySQL では x")])], "p/x.md#値": [note("MySQL では y")] },
      },
      relationShown: { parts: { anchors: {} }, notes: { "p/x.md#値": [note("MySQL では x", [note("残す")])] } },
    };

    // WHEN
    const result = withoutHidden(page, hidden);

    // THEN
    expect(result.relation).toEqual({
      ends: ["a", "b"],
      parts: { anchors: {} },
      notes: { "p/x.md#規則": [note("残す")] },
    });
    expect(result.relationShown?.notes).toEqual({});
  });

  it("keeps the page as it is when nothing is hidden", () => {
    // GIVEN
    const page: SitePage = { path: "/m", viewId: "m", title: "M", flows: [group] };

    // WHEN
    const result = withoutHidden(page, new Set());

    // THEN
    expect(result).toBe(page);
  });
});
