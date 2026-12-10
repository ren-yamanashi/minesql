import type { RootContent } from "mdast";
import { describe, expect, it } from "vite-plus/test";
import { inlineMarkdown, parseMarkdown } from "../extract/markdown.ts";
import type { PageBand } from "./bands.ts";
import type { PageChoiceTable } from "./choices.ts";
import type { PageCompare } from "./compare.ts";
import { groupWithDisplay, withDisplayTexts } from "./display-texts.ts";
import { textEdits } from "./display-words.ts";
import type { PageFlowGroup, PageNote } from "./flows.ts";
import type { PageFormula } from "./formulas.ts";
import type { PageInterval } from "./intervals.ts";
import type { PageLinks } from "./links.ts";
import type { PageMatrix } from "./model-tables.ts";
import type { PageClassDiagram } from "./models.ts";
import type { SitePage } from "./pages.ts";
import type { PageSpecTables } from "./spec-tables.ts";
import type { PageStateDiagram } from "./states.ts";
import type { PageTree, PageTreeNode } from "./trees.ts";

const fixed = "固定 (MySQL は可変)";
const title = "MySQL での仕様";
const display = (text: string) => textEdits(text, text.endsWith("(MySQL は可変)"));
const note = (text: string, children: PageNote[] = []): PageNote => ({ text, children });
const treeNode = (id: string, description: string[], children: PageTreeNode[] = []): PageTreeNode => ({
  id,
  lines: [id],
  tags: [],
  faded: false,
  description,
  children,
});
const compare: PageCompare = {
  id: "m/a.md#節 (compare)",
  section: "m/a.md#節",
  at: 1,
  columns: [title, "後"],
  rows: [{ left: [{ kind: "items", subtitle: "鍵", items: [note(fixed)] }], right: [{ kind: "drawing", id: "d" }] }],
  texts: [title, fixed],
};
/** The text of the first item of the first list of the first of the lists of nodes. */
const firstText = (lists: { nodes: RootContent[] }[] | undefined) => {
  const [list] = lists?.[0]?.nodes ?? [];
  const [item] = list?.type === "list" ? list.children : [];
  const [paragraph] = item?.children ?? [];
  return paragraph?.type === "paragraph" ? inlineMarkdown(paragraph.children) : undefined;
};

const group: PageFlowGroup = {
  flows: [],
  notes: { a: [note(title, [note(fixed)])] },
  choices: [{ id: "t", intro: fixed }, { id: "u" }] as PageChoiceTable[],
  bands: [{ id: "band", above: [note(fixed)] }] as PageBand[],
  intervals: [
    { id: "i", title: "区間", at: 1, stages: [], limits: [{ name: "上限", description: fixed, spans: [] }] },
  ] satisfies PageInterval[],
  links: [
    {
      id: "links",
      lines: [
        { left: "l", right: "r", label: fixed },
        { left: "l", right: "s" },
      ],
    },
  ] as PageLinks[],
  trees: [
    { id: "tree", title: "木", at: 1, roots: [treeNode("r", [title], [treeNode("c", [fixed])])] },
  ] satisfies PageTree[],
  matrices: [
    {
      id: "matrix",
      title: "表",
      at: 1,
      heads: [],
      groups: [],
      rows: [
        { heads: ["1"], values: [], mark: [title, fixed] },
        { heads: ["2"], values: [] },
      ],
    },
  ] satisfies PageMatrix[],
  formulas: [{ id: "f", item: fixed }] as PageFormula[],
  compares: [compare],
  states: [
    {
      id: "s",
      title: "状態",
      at: 1,
      start: "A",
      rows: [],
      tail: [],
      transitions: [],
      states: [{ id: "A", name: "A", meaning: ["説明", fixed] }, { id: "B" }],
      sideStates: { title, states: [] },
      events: { title: "出来事", items: [fixed] },
    },
  ] satisfies PageStateDiagram[],
  prose: [{ id: "p", title, at: 1, nodes: parseMarkdown(`- ${fixed}`).children }],
  specTables: [{ id: "t", tables: [{ id: "t", heading: title }] }] as PageSpecTables[],
};

describe("groupWithDisplay", () => {
  it("writes the texts of the specification of every way the group shows them as the display says", () => {
    // WHEN
    const result = groupWithDisplay(group, display);

    // THEN
    expect(result.notes).toEqual({ a: [note("MySQL の仕様", [note("固定")])] });
    expect(result.choices?.map((table) => table.intro)).toEqual(["固定", undefined]);
    expect(result.bands?.[0]?.above).toEqual([note("固定")]);
    expect(result.intervals?.[0]?.limits).toEqual([{ name: "上限", description: "固定", spans: [] }]);
    expect(result.links?.[0]?.lines).toEqual([
      { left: "l", right: "r", label: "固定" },
      { left: "l", right: "s" },
    ]);
    expect(result.trees?.[0]?.roots).toEqual([treeNode("r", ["MySQL の仕様"], [treeNode("c", ["固定"])])]);
    expect(result.matrices?.[0]?.rows.map((row) => row.mark)).toEqual([["MySQL の仕様", "固定"], undefined]);
    expect(result.formulas?.[0]?.item).toBe("固定");
    expect(result.compares?.[0]).toMatchObject({
      columns: ["MySQL の仕様", "後"],
      rows: [{ left: [{ subtitle: "鍵", items: [note("固定")] }], right: [{ kind: "drawing", id: "d" }] }],
      texts: ["MySQL の仕様", "固定"],
    });
    expect(result.states?.[0]).toMatchObject({
      states: [{ id: "A", name: "A", meaning: ["説明", "固定"] }, { id: "B" }],
      sideStates: { title: "MySQL の仕様", states: [] },
      events: { title: "出来事", items: ["固定"] },
    });
    expect(result.prose?.[0]?.title).toBe("MySQL の仕様");
    expect(firstText(result.prose)).toBe("固定");
    expect(result.specTables?.[0]?.tables[0]?.heading).toBe("MySQL の仕様");
  });

  it("writes a heading among the notes as the display says, and keeps it a heading", () => {
    // WHEN
    const result = groupWithDisplay(
      { flows: [], notes: { a: [{ text: title, children: [], heading: true }] } },
      display,
    );

    // THEN
    expect(result.notes).toEqual({ a: [{ text: "MySQL の仕様", children: [], heading: true }] });
  });

  it("adds no way the group does not have", () => {
    // WHEN
    const result = groupWithDisplay({ flows: [] }, display);

    // THEN
    expect(result).toEqual({ flows: [] });
  });
});

describe("withDisplayTexts", () => {
  it("writes the texts of the groups, the classes, the chooser and the relation", () => {
    // GIVEN
    const classes = [{ id: "c", classes: [{ name: "A", description: [fixed, "残す"] }] }] as PageClassDiagram[];
    const page: SitePage = {
      path: "/m",
      viewId: "m",
      title: "M",
      flows: [{ flows: [], notes: { b: [note(fixed)] } }],
      mainFlow: { heading: "h", restHeading: "r", group: { flows: [], notes: { a: [note(title)] } } },
      classes,
      chooser: { options: [{ element: "m.e", title: "E", compare }] },
      relation: { ends: ["a", "b"], parts: { anchors: {} }, texts: [fixed] },
      relationShown: { parts: { anchors: {} }, texts: [title] },
    };

    // WHEN
    const result = withDisplayTexts(page, display);

    // THEN
    expect(result.flows).toEqual([{ flows: [], notes: { b: [note("固定")] } }]);
    expect(result.mainFlow?.group).toEqual({ flows: [], notes: { a: [note("MySQL の仕様")] } });
    expect(result.classes?.[0]?.classes[0]?.description).toEqual(["固定", "残す"]);
    expect(result.chooser?.options[0]?.compare.texts).toEqual(["MySQL の仕様", "固定"]);
    expect(result.relation).toEqual({ ends: ["a", "b"], parts: { anchors: {} }, texts: ["固定"] });
    expect(result.relationShown?.texts).toEqual(["MySQL の仕様"]);
  });

  it("writes the texts of the notes below a class diagram", () => {
    // GIVEN
    const classes = [{ id: "c", classes: [], notes: [note(fixed)] }] as unknown as PageClassDiagram[];
    const page: SitePage = { path: "/m", viewId: "m", title: "M", classes };

    // WHEN
    const result = withDisplayTexts(page, display);

    // THEN
    expect(result.classes?.[0]?.notes).toEqual([note("固定")]);
  });

  it("writes the texts of the notes below a further diagram, and keeps one without notes as it is", () => {
    // GIVEN
    const page: SitePage = {
      path: "/m",
      viewId: "m",
      title: "M",
      moreDiagrams: [
        { viewId: "m_2", title: "図", notes: [note(fixed, [note(title)])] },
        { viewId: "m_3", title: "図" },
      ],
    };

    // WHEN
    const result = withDisplayTexts(page, display);

    // THEN
    expect(result.moreDiagrams).toEqual([
      { viewId: "m_2", title: "図", notes: [note("固定", [note("MySQL の仕様")])] },
      { viewId: "m_3", title: "図" },
    ]);
  });

  it("writes the texts of the notes at the end of the sections of the relation's parts", () => {
    // GIVEN
    const page: SitePage = {
      path: "/p",
      viewId: "p",
      title: "P",
      relation: { ends: ["a", "b"], parts: { anchors: {} }, notes: { "p/x.md#規則": [note(fixed, [note(title)])] } },
      relationShown: { parts: { anchors: {} }, notes: { "p/x.md#値": [note(title)] } },
    };

    // WHEN
    const result = withDisplayTexts(page, display);

    // THEN
    expect(result.relation?.notes).toEqual({ "p/x.md#規則": [note("固定", [note("MySQL の仕様")])] });
    expect(result.relationShown?.notes).toEqual({ "p/x.md#値": [note("MySQL の仕様")] });
  });
});
