import { describe, expect, it } from "vite-plus/test";
import { examples } from "./examples";
import { flowOf, missingEdges, pathOf, ruleText } from "./flow-path";
import { findNode, treesOf } from "./tree";

describe.each(examples)("example $id", ({ initial, steps }) => {
  it("names flow steps that the model has", () => {
    // GIVEN
    const named = steps.flatMap((step) => [...(step.passes ?? []), step.step].map((id) => ({ flow: step.flow, id })));

    // WHEN
    const missing = named.filter(({ flow, id }) => !(id in flowOf(flow).steps));

    // THEN
    expect(missing).toEqual([]);
  });

  it("names rules and parts of rules that the model has", () => {
    // GIVEN
    const refs = steps.flatMap((step) => step.rules ?? []);

    // WHEN
    const texts = refs.map(ruleText);

    // THEN
    expect(texts.filter((text) => text === "")).toEqual([]);
  });

  it("follows the edges of the flow except where it says why it does not", () => {
    // GIVEN / WHEN
    const missing = missingEdges(steps);

    // THEN
    expect(missing.filter(({ gap }) => gap === undefined)).toEqual([]);
    expect(missing).toHaveLength(steps.filter(({ gap }) => gap !== undefined).length);
  });

  it("ends with a tree whose pointers and links agree with the keys", () => {
    // GIVEN
    const trees = treesOf(initial, steps);

    // WHEN
    const last = trees[trees.length - 1];

    // THEN
    const levels = [...new Set(last.nodes.map((node) => node.level))];
    for (const level of levels) {
      const nodes = last.nodes.filter((node) => node.level === level);
      expect(nodes.map((node) => node.next)).toEqual([...nodes.slice(1).map((node) => node.id), undefined]);
      const keys = nodes.flatMap((node) => node.records.map((record) => (record.key === "min" ? -1 : record.key)));
      expect(keys).toEqual([...new Set(keys)].sort((a, b) => a - b));
    }
    const children = last.nodes.flatMap((node) => node.records.flatMap((record) => record.child ?? []));
    expect(children.toSorted()).toEqual(
      last.nodes.flatMap((node) => (node.id === last.root ? [] : [node.id])).toSorted(),
    );
    const pointers = last.nodes.flatMap((node) => node.records).filter((record) => typeof record.key === "number");
    for (const { key, child } of pointers.filter((record) => record.child !== undefined)) {
      const first = findNode(last, child ?? "").records[0].key;
      expect(first).toBe(key);
    }
  });
});

describe("pathOf", () => {
  it("tells the answer of a decision from the step that follows it", () => {
    // GIVEN
    const { steps } = examples[1];

    // WHEN
    const path = pathOf(steps, 0);

    // THEN
    expect(path.map(({ id, answer }) => [id, answer])).toEqual([
      ["leaf-latch", undefined],
      ["fits", "いいえ"],
      ["fits-after-reorganize", "いいえ"],
    ]);
  });
});
