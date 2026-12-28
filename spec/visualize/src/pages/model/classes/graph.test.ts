import { describe, expect, it } from "vite-plus/test";
import { childrenOf, classModel, graphOf } from "./graph";

const levels = [undefined, ...Object.keys(classModel.elements).filter((id) => childrenOf(classModel, id).length > 0)];

const model = {
  elements: {
    tree: { name: "Tree", boundary: false },
    "tree.node": {
      name: "Node",
      parent: "tree",
      boundary: false,
      kinds: { Leaf: {} },
      attributes: { latch: { values: ["S", "X"], note: "one", when: "held" }, level: {} },
    },
    "tree.node.header": { name: "Header", parent: "tree.node", boundary: false },
    "tree.node.record": { name: "Record", parent: "tree.node", boundary: false },
    "tree.cursor": { name: "Cursor", parent: "tree", boundary: false, role: "operation" as const },
    disk: { name: "Disk", boundary: true },
  },
  relations: {
    read: { kind: "uses" as const, from: "tree", to: "disk", label: "reads", count: 1 },
    write: { kind: "uses" as const, from: "tree.node", to: "disk", label: "writes" },
    has: { kind: "composes" as const, from: "tree.node", to: "tree.node.header" },
    child: { kind: "references" as const, from: "tree.node.record", to: "tree.node", label: "child" },
    at: { kind: "references" as const, from: "tree.cursor", to: "tree.node.record", label: "at" },
  },
};
const linesOf = (frame?: string) =>
  graphOf(model, frame).lines.map(({ kind, from, to, labels }) => [kind, from, to, labels]);

describe("graphOf", () => {
  it("draws every element and every kind of an element in the diagram of one level", () => {
    // GIVEN
    const { elements } = classModel;
    const kinds = Object.entries(elements).flatMap(([id, element]) =>
      Object.keys(element.kinds ?? {}).map((name) => `${id}#${name}`),
    );

    // WHEN
    const drawn = levels.flatMap((level) =>
      graphOf(classModel, level)
        .boxes.filter(({ frame, look }) => look !== "group" && (level === undefined || frame !== undefined))
        .map(({ id }) => id),
    );

    // THEN
    expect(drawn.sort()).toEqual([...Object.keys(elements), ...kinds].sort());
  });

  it("draws every relation in some level, but for a part that the frame around it shows", () => {
    // GIVEN
    const { elements, relations } = classModel;
    const shown = Object.entries(relations).filter(
      ([, { kind, from, to }]) => !(kind === "composes" && elements[to].parent === from),
    );

    // WHEN
    const drawn = new Set(levels.flatMap((level) => graphOf(classModel, level).lines.flatMap(({ labels }) => labels)));

    // THEN
    const missing = shown.filter(([, { label }]) => ![...drawn].some((one) => one.startsWith(label ?? "")));
    expect(missing.map(([id]) => id)).toEqual([]);
  });

  it("gives no label to a line whose relation has neither a name nor a number", () => {
    // GIVEN
    const nameless = { ...model, relations: { at: { ...model.relations.at, label: undefined } } };

    // WHEN
    const { lines } = graphOf(nameless, "tree");

    // THEN
    expect(lines.filter(({ kind }) => kind === "references").map(({ labels }) => labels)).toEqual([[]]);
  });

  it("draws the module as one box, with the relations of all that is in it as those of the box", () => {
    // GIVEN: a module that reads the disk, and a part of it that writes the disk

    // WHEN
    const { boxes } = graphOf(model);

    // THEN
    expect(boxes.map(({ id, look, frame, inside }) => [id, look, frame, inside])).toEqual([
      ["tree", "element", undefined, ["Node", "Cursor"]],
      ["disk", "outside", undefined, []],
    ]);
    expect(linesOf()).toEqual([["uses", "tree", "disk", ["reads [1]", "writes"]]]);
  });

  it("puts what operations use in a group of its own", () => {
    // GIVEN: a node, and a cursor that operations use

    // WHEN
    const { boxes } = graphOf(model, "tree");

    // THEN
    expect(boxes.map(({ id, look, frame }) => [id, look, frame])).toEqual([
      ["tree", "frame", undefined],
      ["tree operation", "group", "tree"],
      ["tree.node", "element", "tree"],
      ["tree.node#Leaf", "kind", "tree"],
      ["tree.cursor", "element", "tree operation"],
      ["disk", "outside", undefined],
    ]);
    expect(boxes.find(({ id }) => id === "tree.node")?.rows).toEqual([
      { text: "latch: S | X", hint: "one。あるとき: held" },
      { text: "level", hint: undefined },
    ]);
    expect(linesOf("tree")).toEqual([
      ["inherits", "tree.node#Leaf", "tree.node", []],
      ["uses", "tree", "disk", ["reads [1]"]],
      ["uses", "tree.node", "disk", ["writes"]],
      ["references", "tree.cursor", "tree.node", ["at"]],
    ]);
  });

  it("draws a pointer from a part to its whole as one to another of the kind of the whole", () => {
    // GIVEN: a record that points at a child node

    // WHEN
    const lines = linesOf("tree.node");

    // THEN
    expect(lines).toEqual([
      ["uses", "tree.node", "disk", ["writes"]],
      ["references", "tree.node.record", "other tree.node", ["child"]],
      ["references", "tree.cursor", "tree.node.record", ["at"]],
    ]);
  });
});
