import { describe, expect, it } from "vite-plus/test";
import { classModel, graphOf } from "./graph";

describe("graphOf", () => {
  it("draws every element, every kind of an element and every relation of the model", () => {
    // GIVEN
    const { elements, relations } = classModel;
    const kinds = Object.values(elements).flatMap((element) => Object.keys(element.kinds ?? {}));

    // WHEN
    const { boxes, lines } = graphOf(classModel);

    // THEN
    expect(boxes).toHaveLength(Object.keys(elements).length + kinds.length);
    expect(lines.filter(({ kind }) => kind === "inherits")).toHaveLength(kinds.length);
    expect(lines.flatMap(({ item }) => item ?? [])).toEqual(Object.keys(relations).map((id) => `relations.${id}`));
  });

  it("puts the elements of the module in its frame, with a line from a part to its whole unless that is the frame", () => {
    // GIVEN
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
        disk: { name: "Disk", boundary: true },
      },
      relations: { read: { kind: "uses" as const, from: "tree", to: "disk", label: "reads", count: 1 } },
    };

    // WHEN
    const { boxes, lines } = graphOf(model);

    // THEN
    expect(boxes.map(({ id, look, frame }) => [id, look, frame])).toEqual([
      ["tree", "frame", undefined],
      ["tree.node", "element", "tree"],
      ["tree.node#Leaf", "kind", "tree"],
      ["tree.node.header", "element", "tree"],
      ["disk", "outside", undefined],
    ]);
    expect(boxes[1].rows).toEqual([
      { text: "latch: S | X", hint: "one。あるとき: held" },
      { text: "level", hint: undefined },
    ]);
    expect(lines.map(({ kind, from, to, label, count }) => [kind, from, to, label, count])).toEqual([
      ["inherits", "tree.node#Leaf", "tree.node", undefined, undefined],
      ["composes", "tree.node", "tree.node.header", undefined, undefined],
      ["uses", "tree", "disk", "reads", "1"],
    ]);
  });
});
