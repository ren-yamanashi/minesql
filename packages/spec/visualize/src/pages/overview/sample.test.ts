import { describe, expect, it } from "vite-plus/test";
import { chainOf } from "../operate/node/node-page";
import { keyText, kindOf, nodePageOf, sampleTree } from "./sample";

describe("sampleTree", () => {
  it("has a node of each kind, and one leaf from which a record has been removed", () => {
    // WHEN
    const kinds = new Set(sampleTree.nodes.map((node) => kindOf(sampleTree, node)));
    const holed = sampleTree.nodes.filter(({ holes }) => holes.length > 0);

    // THEN
    expect([...kinds].sort()).toEqual(["ブランチノード", "リーフノード", "ルートノード"].sort());
    expect(holed.map(({ level }) => level)).toEqual([0]);
  });
});

describe("nodePageOf", () => {
  it("links the records of the node in the order of the tree, between the two end records", () => {
    for (const node of sampleTree.nodes) {
      // WHEN
      const page = nodePageOf(node);

      // THEN
      const keys = node.records.map(({ key }) => (key === "min" ? "最小" : String(key)));
      const chain = chainOf(page).map((name) => (typeof name === "number" ? keyText(name) : name));
      expect(chain).toEqual(["infimum", ...keys, "supremum"]);
      expect(page.free).toHaveLength(node.holes.length);
    }
  });
});
