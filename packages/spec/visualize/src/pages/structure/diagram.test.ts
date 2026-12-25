import { describe, expect, it } from "vite-plus/test";
import { toDiagram } from "./diagram";
import { structureModel, type Element, type StructureModel } from "./structure-model";
import { views, type ViewDefinition } from "./views";

const source = { section: "節", lines: [1] };

function element(name: string, more: Partial<Element> = {}): Element {
  return { name, boundary: false, source, ...more };
}

// The relation ids are ones that relation-kinds.ts gives a kind, but for `added`
const model: StructureModel = {
  module: { file: "a.md" },
  elements: {
    btree: element("木"),
    "btree.node": element("ノード", { parent: "btree", attributes: { 空き: { summary: "残り" } } }),
    "btree.node.slot": element("スロット", { parent: "btree.node" }),
    "btree.record": element("レコード", { parent: "btree" }),
    user: element("使う側", { boundary: true }),
    alone: element("関係の無い側", { boundary: true }),
  },
  relations: {
    "node-siblings": { from: "btree.node", to: "btree.node", label: "隣を指す", source },
    "node-records": { from: "btree.node", to: "btree.record", source },
    "slot-owner": { from: "btree.node.slot", to: "btree.record", label: "指す", count: 1, source },
    "statistics-node": { from: "user", to: "btree.node", label: "読む", source },
    added: { from: "user", to: "btree.node.slot", label: "足した関係", source },
  },
  rules: {},
};

function viewThat(shows: ViewDefinition["shows"]): ViewDefinition {
  const view = views.find((candidate) => candidate.shows === shows);
  if (view === undefined) throw new Error(`no view shows ${shows}`);
  return view;
}

describe("toDiagram of the neighbours", () => {
  it("draws the module as one box, and lists the modules without a relation apart", () => {
    // GIVEN
    const view = viewThat("neighbours");

    // WHEN
    const diagram = toDiagram(model, view, "whole");

    // THEN
    expect(diagram.boxes.map((box) => box.id)).toEqual(["btree", "user"]);
    expect(diagram.unrelated).toEqual(["alone"]);
  });

  it("ends the lines at the child of the module that has the end in it", () => {
    // GIVEN
    const view = viewThat("neighbours");

    // WHEN
    const diagram = toDiagram(model, view, "part");

    // THEN
    expect(diagram.lines.map(({ id, to }) => [id, to])).toEqual([
      ["statistics-node", "btree.node"],
      ["added", "btree.node"],
    ]);
  });

  it("draws a relation that has no kind yet, and reports it", () => {
    // GIVEN
    const view = viewThat("neighbours");

    // WHEN
    const diagram = toDiagram(model, view, "part");

    // THEN
    expect(diagram.lines.find((line) => line.id === "added")?.kind).toBe("unknown");
    expect(diagram.withoutKind).toEqual(["added"]);
  });
});

describe("toDiagram of the parts", () => {
  it("draws the relations between the children, with those of a child to itself", () => {
    // GIVEN
    const view = viewThat("parts");

    // WHEN
    const diagram = toDiagram(model, view, "whole");

    // THEN
    expect(diagram.lines.map((line) => line.id)).toEqual(["node-siblings", "node-records"]);
  });

  it("labels a relation without a label by its kind", () => {
    // GIVEN
    const view = viewThat("parts");

    // WHEN
    const diagram = toDiagram(model, view, "whole");

    // THEN
    expect(diagram.lines.find((line) => line.id === "node-records")?.label).toBe("持つ");
  });
});

describe("toDiagram of the contents", () => {
  it("puts what the element holds and its attributes in its frame", () => {
    // GIVEN
    const view = viewThat("contents");

    // WHEN
    const diagram = toDiagram(model, view, "whole");

    // THEN
    expect(diagram.boxes.map(({ name, parent }) => [name, parent])).toEqual([
      ["ノード", null],
      ["スロット", "btree.node"],
      ["レコード", "btree.node"],
      ["空き", "btree.node"],
    ]);
  });

  it("draws the relations between the boxes in the frame, with their counts", () => {
    // GIVEN
    const view = viewThat("contents");

    // WHEN
    const diagram = toDiagram(model, view, "whole");

    // THEN
    expect(diagram.lines.map(({ id, label }) => [id, label])).toEqual([["slot-owner", "指す\n個数: 1"]]);
  });
});

describe("the views of the model", () => {
  it("show each relation in at least one of them", () => {
    // GIVEN
    const relations = Object.keys(structureModel.relations);

    // WHEN
    const drawn = views.flatMap((view) => toDiagram(structureModel, view, "part").lines.map((line) => line.id));

    // THEN
    expect(relations.filter((id) => !drawn.includes(id))).toEqual([]);
  });
});
