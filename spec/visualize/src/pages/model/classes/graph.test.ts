import { describe, expect, it } from "vite-plus/test";
import { BTREE, models } from "../../../model/model";
import { childrenOf, type ClassModel, graphOf } from "./graph";

const classModel = models[BTREE] as unknown as ClassModel;
const levels = [undefined, ...Object.keys(classModel.elements).filter((id) => childrenOf(classModel, id).length > 0)];

const model = {
  elements: {
    tree: { name: "Tree", boundary: false },
    "tree.node": {
      name: "Node",
      parent: "tree",
      boundary: false,
      kinds: { Leaf: {} },
    },
    "tree.node.header": { name: "Header", parent: "tree.node", boundary: false },
    "tree.node.record": { name: "Record", parent: "tree.node", boundary: false },
    "tree.cursor": { name: "Cursor", parent: "tree", boundary: false, role: "operation" as const },
    disk: { name: "Disk", boundary: true },
  },
  relations: {
    read: { kind: "uses" as const, from: "tree", to: "disk" },
    write: { kind: "uses" as const, from: "tree.node", to: "disk" },
    has: { kind: "composes" as const, from: "tree.node", to: "tree.node.header" },
    child: { kind: "references" as const, from: "tree.node.record", to: "tree.node" },
    at: { kind: "references" as const, from: "tree.cursor", to: "tree.node.record" },
  },
};
const linesOf = (frame?: string) =>
  graphOf(model, frame).lines.map(({ kind, from, to, items }) => [kind, from, to, items]);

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
    const drawn = new Set(levels.flatMap((level) => graphOf(classModel, level).lines.flatMap(({ items }) => items)));

    // THEN
    const missing = shown.filter(([id]) => !drawn.has(`relations.${id}`));
    expect(missing.map(([id]) => id)).toEqual([]);
  });

  it("draws the module as one box, with the relations of all that is in it as one line of the box", () => {
    // GIVEN: a module that reads the disk, and a part of it that writes the disk

    // WHEN
    const { boxes } = graphOf(model);

    // THEN
    expect(boxes.map(({ id, look, frame, opens }) => [id, look, frame, opens])).toEqual([
      ["tree", "element", undefined, true],
      ["disk", "outside", undefined, false],
    ]);
    expect(linesOf()).toEqual([["uses", "tree", "disk", ["relations.read", "relations.write"]]]);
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
    expect(linesOf("tree")).toEqual([
      ["inherits", "tree.node#Leaf", "tree.node", []],
      ["uses", "tree", "disk", ["relations.read"]],
      ["uses", "tree.node", "disk", ["relations.write"]],
      ["references", "tree.cursor", "tree.node", ["relations.at"]],
    ]);
  });

  it("draws a pointer from a part to its whole as one to another of the kind of the whole", () => {
    // GIVEN: a record that points at a child node

    // WHEN
    const lines = linesOf("tree.node");

    // THEN
    expect(lines).toEqual([
      ["uses", "tree.node", "disk", ["relations.write"]],
      ["references", "tree.node.record", "other tree.node", ["relations.child"]],
      ["references", "tree.cursor", "tree.node.record", ["relations.at"]],
    ]);
  });
});
