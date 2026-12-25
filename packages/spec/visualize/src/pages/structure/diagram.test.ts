import { describe, expect, it } from "vite-plus/test";
import { frameBoxKinds, toDiagram } from "./diagram";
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

describe("toDiagram of the contents, for what the element holds by a relation", () => {
  it("marks the box of an element that is in the frame by a relation, and not as a part of it", () => {
    // GIVEN: the record is a child of the tree, and the node holds it by a relation without a label
    const view = viewThat("contents");

    // WHEN
    const diagram = toDiagram(model, view, "whole");

    // THEN
    expect(diagram.boxes.map(({ name, held }) => [name, held])).toEqual([
      ["ノード", undefined],
      ["スロット", undefined],
      ["レコード", "ノードが持つ (関係)"],
      ["空き", undefined],
    ]);
  });

  it("explains the two ways a box is in a frame only for a diagram that has both", () => {
    // GIVEN
    const withHeld = toDiagram(model, viewThat("contents"), "whole");
    const without = toDiagram(model, viewThat("parts"), "whole");

    // WHEN
    const kinds = [frameBoxKinds(withHeld), frameBoxKinds(without)];

    // THEN
    expect(kinds.map((kind) => kind.map(({ held }) => held))).toEqual([[false, true], []]);
  });
});

describe("toDiagram for an element with children that no view opens", () => {
  // The cursor has a child and no view of its own, and the node has one
  const nested: StructureModel = {
    ...model,
    elements: {
      ...model.elements,
      "btree.cursor": element("カーソル", { parent: "btree" }),
      "btree.cursor.saved": element("保存した位置", { parent: "btree.cursor" }),
    },
    relations: {
      ...model.relations,
      "saved-position-buffer": { from: "btree.cursor.saved", to: "user", label: "控える", source },
    },
  };

  it("draws it as a frame in the parts, with its children in it", () => {
    // GIVEN
    const view = viewThat("parts");

    // WHEN
    const diagram = toDiagram(nested, view, "whole");

    // THEN
    expect(diagram.boxes.map(({ id, parent }) => [id, parent])).toEqual([
      ["btree", null],
      ["btree.node", "btree"],
      ["btree.record", "btree"],
      ["btree.cursor", "btree"],
      ["btree.cursor.saved", "btree.cursor"],
    ]);
  });

  it("names the end that the model gives in the label of a line of the neighbours that ends at the box around it", () => {
    // GIVEN
    const view = viewThat("neighbours");

    // WHEN
    const diagram = toDiagram(nested, view, "part");

    // THEN
    const lines = diagram.lines.map(({ id, from, label }) => [id, from, label]);
    expect(lines).toContainEqual(["saved-position-buffer", "btree.cursor", "保存した位置: 控える"]);
    expect(lines).toContainEqual(["statistics-node", "user", "読む"]);
  });
});

describe("the views of the model", () => {
  it("draw each element as a box, or list it apart, in at least one of them", () => {
    // GIVEN
    const elements = Object.keys(structureModel.elements);

    // WHEN
    const drawn = views.flatMap((view) => {
      const { boxes, unrelated } = toDiagram(structureModel, view, "whole");
      return [...boxes.map((box) => box.elementId), ...unrelated];
    });

    // THEN
    expect(elements.filter((id) => !drawn.includes(id))).toEqual([]);
  });

  it("show each relation in at least one of them", () => {
    // GIVEN
    const relations = Object.keys(structureModel.relations);

    // WHEN
    const drawn = views.flatMap((view) => toDiagram(structureModel, view, "part").lines.map((line) => line.id));

    // THEN
    expect(relations.filter((id) => !drawn.includes(id))).toEqual([]);
  });
});
