import { describe, expect, it } from "vite-plus/test";
import { changesOf } from "./changes";
import { layout, mixScenes } from "./layout";
import { applyOp, findNode, treesOf, type Tree, type TreeOp } from "./tree";

const tree: Tree = {
  root: "root",
  capacity: 3,
  nodes: [{ id: "root", page: 1, level: 0, records: [{ key: 1 }, { key: 2 }, { key: 3 }] }],
};

const split: TreeOp[] = [
  { op: "add-node", node: "new", page: 2, beside: "root", side: "right" },
  { op: "move-records", from: "root", to: "new", keys: [2, 3] },
];

describe("applyOp", () => {
  it("moves the named records to another node", () => {
    // GIVEN / WHEN
    const after = split.reduce(applyOp, tree);

    // THEN
    expect(findNode(after, "root").records).toEqual([{ key: 1 }]);
    expect(findNode(after, "new").records).toEqual([{ key: 2 }, { key: 3 }]);
  });

  it("raises the root and leaves its records on the level they were on", () => {
    // GIVEN / WHEN
    const after = applyOp(tree, { op: "raise-root", to: "new", page: 2 });

    // THEN
    expect(findNode(after, "root")).toMatchObject({ page: 1, level: 1, records: [] });
    expect(findNode(after, "new")).toMatchObject({ page: 2, level: 0, records: tree.nodes[0].records });
  });

  it("rejects a record that a full node cannot take", () => {
    // GIVEN
    const op: TreeOp = { op: "add-record", node: "root", record: { key: 4 } };

    // WHEN / THEN
    expect(() => applyOp(tree, op)).toThrow("more than 3");
  });
});

describe("changesOf", () => {
  it("tells the moved records and the places they left", () => {
    // GIVEN
    const [before, after] = treesOf(tree, [{ ops: split }]);

    // WHEN
    const changes = changesOf(before, after, split);

    // THEN
    expect([...changes.records]).toEqual(["key:2", "key:3"]);
    expect([...changes.nodes]).toEqual(["new"]);
    expect(changes.ghosts).toEqual([
      { node: "root", index: 1, key: 2 },
      { node: "root", index: 2, key: 3 },
    ]);
    expect(changes.moves).toEqual([{ from: "root", to: "new", fromIndexes: [1, 2], toIndexes: [0, 1] }]);
  });

  it("tells the link that a node put between two others replaces", () => {
    // GIVEN
    const linked = applyOp(split.reduce(applyOp, tree), { op: "link", nodes: ["root", "new"] });
    const between = applyOp(linked, { op: "add-node", node: "mid", page: 3, beside: "root", side: "right" });
    const ops: TreeOp[] = [{ op: "link", nodes: ["root", "mid", "new"] }];

    // WHEN
    const changes = changesOf(between, ops.reduce(applyOp, between), ops);

    // THEN
    expect([...changes.links]).toEqual(["root mid", "mid new"]);
    expect(changes.removedLinks).toEqual([{ left: "root", right: "new" }]);
  });
});

describe("layout", () => {
  it("keeps a node in its place when a node comes beside it", () => {
    // GIVEN
    const trees = treesOf(tree, [{ ops: split }]);

    // WHEN
    const { scenes } = layout(trees);

    // THEN
    expect(scenes[1].nodes.get("root")).toEqual(scenes[0].nodes.get("root"));
  });
});

describe("mixScenes", () => {
  it("puts a moved record halfway between its places", () => {
    // GIVEN
    const { scenes } = layout(treesOf(tree, [{ ops: split }]));
    const [from, to] = scenes.map((scene) => scene.records.get("key:2")?.x ?? 0);

    // WHEN
    const half = mixScenes(scenes[0], scenes[1], 0.5);

    // THEN
    expect(half.records.get("key:2")?.x).toBe((from + to) / 2);
  });
});
