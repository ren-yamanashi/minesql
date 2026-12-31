import * as fc from "fast-check";
import { describe, expect, it } from "vite-plus/test";
import { btreeModel } from "../../../model/model";
import { missingEdges } from "../testing/model-checks";
import {
  EDGES_NOT_IN_MODEL,
  heightOf,
  holdsAll,
  leavesOf,
  marksOf,
  passes,
  problemsOf,
  stepOf,
} from "../testing/properties";
import { findNode, type Tree } from "../tree";
import { levelOf } from "./edit";
import { emptyTree, type Operation, run, treeAfter } from "./run";

const inserts = (...keys: number[]): Operation[] => keys.map((key) => ({ kind: "insert", key }));

const MAX_KEY = 60;

const anyKey = fc.integer({ min: 1, max: MAX_KEY });

const anySize = fc.constantFrom(undefined, 1, 2);

const writes = (weights: { insert: number; other: number }): fc.Arbitrary<Operation> =>
  fc.oneof(
    {
      weight: weights.insert,
      arbitrary: fc.record({ kind: fc.constant("insert" as const), key: anyKey, size: anySize }),
    },
    { weight: weights.other, arbitrary: fc.record({ kind: fc.constant("delete" as const), key: anyKey }) },
    { weight: weights.other, arbitrary: fc.constant<Operation>({ kind: "purge" }) },
    { weight: weights.other, arbitrary: fc.record({ kind: fc.constant("rollback" as const), key: anyKey }) },
    { weight: 2, arbitrary: fc.record({ kind: fc.constant("update" as const), key: anyKey, size: anySize }) },
    { weight: 1, arbitrary: fc.record({ kind: fc.constant("rekey" as const), key: anyKey, to: anyKey }) },
  );

/** Operations that first grow the tree and then shrink it. */
const series: fc.Arbitrary<Operation[]> = fc
  .tuple(
    fc.array(writes({ insert: 6, other: 1 }), { maxLength: 150, size: "max" }),
    fc.array(writes({ insert: 1, other: 4 }), { maxLength: 150, size: "max" }),
  )
  .map(([grow, shrink]) => [...grow, ...shrink]);

/** No insert here is next to the one before it when it would fill the leaf, so none of them splits it early. */
const FULL_LEAF = inserts(10, 30, 20, 40);

/** The leaves are [10], [20, 30, 40] and [50, 60, 70, 80], and 80 is the last insert of the last one. */
const FULL_LAST_LEAF = inserts(10, 20, 30, 40, 50, 70, 60, 80);

const tens = (count: number): number[] => Array.from({ length: count }, (_, at) => (at + 1) * 10);

describe("run", () => {
  it("puts a record next to the last insert alone in a new right node", () => {
    // GIVEN
    const tree = treeAfter(emptyTree, FULL_LAST_LEAF);

    // WHEN
    const after = treeAfter(tree, inserts(90));

    // THEN
    expect(leavesOf(after)).toEqual([[10], [20, 30, 40], [50, 60, 70, 80], [90]]);
  });

  it("splits a leaf that has room when the record comes right after the last insert and would fill it", () => {
    // GIVEN
    const tree = treeAfter(emptyTree, inserts(...tens(7)));

    // WHEN
    const after = treeAfter(tree, inserts(80));

    // THEN
    expect(leavesOf(after)).toEqual([[10], [20, 30, 40], [50, 60, 70], [80]]);
  });

  it("splits the root at the middle even when the record comes right after its last insert", () => {
    // GIVEN
    const tree = treeAfter(emptyTree, FULL_LEAF);

    // WHEN
    const after = treeAfter(tree, inserts(50));

    // THEN
    expect(findNode(tree, tree.root).lastInsert?.key).toBe(40);
    expect(leavesOf(after)).toEqual([
      [10, 20],
      [30, 40, 50],
    ]);
  });

  it("splits at the middle when the record is away from the last insert", () => {
    // GIVEN
    const tree = treeAfter(emptyTree, FULL_LEAF);

    // WHEN
    const after = treeAfter(tree, inserts(15));

    // THEN
    expect(leavesOf(after)).toEqual([
      [10, 15, 20],
      [30, 40],
    ]);
  });

  it("puts the new node on the left when the record comes right before the last insert", () => {
    // GIVEN
    const tree = treeAfter(emptyTree, inserts(40, 30, 20, 10, 15, 5));

    // WHEN
    const after = treeAfter(tree, inserts(3));

    // THEN
    expect(leavesOf(after)).toEqual([[3], [5, 10, 15, 20], [30, 40]]);
  });

  it("uses the room of the right sibling instead of a split", () => {
    // GIVEN
    const tree = treeAfter(emptyTree, [...FULL_LAST_LEAF, ...inserts(90)]);

    // WHEN
    const after = treeAfter(tree, inserts(85));

    // THEN
    expect(leavesOf(after)).toEqual([[10], [20, 30, 40], [50, 60, 70, 80], [85, 90]]);
    expect(findNode(after, after.root).records.map((record) => record.key)).toEqual(["min", 20, 50, 85]);
    const countOf = (one: Tree) => levelOf(one, 0)[3].modified;
    expect(countOf(after)).toBe(countOf(tree) + 1);
  });

  it("raises the tree and keeps the page of the root when the split reaches the root", () => {
    // GIVEN
    const tree = treeAfter(emptyTree, inserts(...tens(8), 100, 90, 110));

    // WHEN
    const after = treeAfter(tree, inserts(85));

    // THEN
    expect([heightOf(tree), heightOf(after)]).toEqual([2, 3]);
    expect(after.root).toBe(tree.root);
  });

  it("packs the node when the places of removed records only fit the new one together", () => {
    // GIVEN
    const tree = treeAfter(emptyTree, [
      ...FULL_LEAF,
      { kind: "delete", key: 10 },
      { kind: "delete", key: 30 },
      { kind: "purge" },
      { kind: "purge" },
    ]);

    // WHEN
    const after = treeAfter(tree, [{ kind: "insert", key: 25, size: 2 }]);

    // THEN
    expect(findNode(tree, tree.root).holes).toEqual([1, 1]);
    expect([leavesOf(after), findNode(after, after.root).holes]).toEqual([[[20, 25, 40]], []]);
  });

  it.each<{ name: string; before: Operation[]; size: number; part: string }>([
    { name: "a leaf without removed records that has no room", before: FULL_LEAF, size: 1, part: "rows.1" },
    {
      name: "a leaf with a removed record that has too little room even when packed",
      before: [...FULL_LEAF, { kind: "delete", key: 10 }, { kind: "purge" }],
      size: 2,
      part: "rows.2",
    },
    {
      name: "a leaf with removed records that has room when packed",
      before: [
        ...FULL_LEAF,
        { kind: "delete", key: 10 },
        { kind: "delete", key: 30 },
        { kind: "purge" },
        { kind: "purge" },
      ],
      size: 2,
      part: "rows.4",
    },
    { name: "a leaf without removed records that has room", before: inserts(10), size: 1, part: "rows.4" },
  ])("names the row of the switch to the pessimistic mode for an insert into $name", ({ before, size, part }) => {
    // GIVEN
    const tree = treeAfter(emptyTree, before);

    // WHEN
    const step = stepOf(tree, { kind: "insert", key: 25, size });

    // THEN
    holdsAll(step);
    const named = step.frames
      .flatMap(({ rules = [] }) => rules)
      .filter(({ rule }) => rule === "insert-switch-to-pessimistic");
    expect(named).toEqual([{ rule: "insert-switch-to-pessimistic", part }]);
    expect(step.frames.some((frame) => passes(frame, "reserve-extent"))).toBe(part !== "rows.4");
  });

  it.each([
    // The fourth insert in the order of the keys fills the root, which is the only leaf
    { name: "the root", before: inserts(...tens(3)), key: 40, height: 1, names: true },
    // The eighth fills the last leaf under the root
    { name: "a leaf under the root", before: inserts(...tens(7)), key: 80, height: 2, names: false },
  ])(
    "names that the early split is judged before the tree grows only for an early split of $name",
    ({ before, key, height, names }) => {
      // GIVEN
      const tree = treeAfter(emptyTree, before);

      // WHEN
      const step = stepOf(tree, { kind: "insert", key });

      // THEN
      holdsAll(step);
      const named = step.frames.flatMap(({ rules = [] }) => rules.map(({ rule }) => rule));
      expect(heightOf(tree)).toBe(height);
      expect(named.filter((rule) => rule === "early-split")).toHaveLength(1);
      expect(named.includes("early-split-before-raise")).toBe(names);
    },
  );

  it.each<{ name: string; before?: Operation[]; height?: number; operation: Operation; counts: number[] }>([
    // The split takes the root alone above the leaf, so only the way down and the leaf take a latch below one
    {
      name: "an insert that splits under the root",
      before: inserts(...tens(7)),
      height: 2,
      operation: { kind: "insert", key: 75 },
      counts: [2, 2, 1],
    },
    // The tree has 3 levels, so a way down takes 2 latches below the root
    { name: "a search", operation: { kind: "search", key: 85 }, counts: [1, 2, 0] },
    // A scan moves 5 times to the next of the 6 leaves
    { name: "a scan over all leaves", operation: { kind: "scan", key: 5 }, counts: [1, 2, 5] },
    // The split starts at the root once more, and takes the two branch nodes and then the leaf with its left sibling
    { name: "an insert that splits", operation: { kind: "insert", key: 165 }, counts: [2, 4, 1] },
    // The scan searches again once, and takes the leaf on the left before the leaf of the key
    {
      name: "a backward scan that searches again",
      before: [...inserts(...tens(13)), { kind: "delete", key: 120 }],
      operation: { kind: "scan", key: 130, isBackward: true, interrupt: { kind: "purge" } },
      counts: [2, 4, 1],
    },
  ])(
    "names where a search starts and the order of the latches on the steps of $name",
    ({ before = inserts(...tens(16)), height = 3, operation, counts }) => {
      // GIVEN
      const tree = treeAfter(emptyTree, before);

      // WHEN
      const step = stepOf(tree, operation);

      // THEN
      holdsAll(step);
      const named = step.frames.flatMap(({ rules = [] }) => rules.map(({ rule }) => rule));
      const countOf = (rule: string) => named.filter((one) => one === rule).length;
      expect(heightOf(tree)).toBe(height);
      expect(["search-from-root", "latch-order", "latch-order-same-level"].map(countOf)).toEqual(counts);
    },
  );

  it("leaves over the rest of a place that a smaller record takes", () => {
    // GIVEN
    const tree = treeAfter(emptyTree, [
      { kind: "insert", key: 10, size: 2 },
      ...inserts(20),
      { kind: "delete", key: 10 },
      { kind: "purge" },
    ]);

    // WHEN
    const after = treeAfter(tree, inserts(30));

    // THEN
    const { holes, lost } = findNode(after, after.root);
    expect({ holes, lost }).toEqual({ holes: [], lost: 1 });
  });

  it("splits a node a second time when the first split leaves too little room", () => {
    // GIVEN
    const tree = treeAfter(emptyTree, [{ kind: "insert", key: 20, size: 2 }, ...inserts(10, 40)]);

    // WHEN
    const after = treeAfter(tree, [{ kind: "insert", key: 30, size: 2 }]);

    // THEN
    // The first split leaves 20 and 40 together, which take 3 of the 4 cells
    expect(leavesOf(after)).toEqual([[10], [20, 30], [40]]);
  });

  it("leaves a deleted record in its node until the purge", () => {
    // GIVEN
    const tree = treeAfter(emptyTree, FULL_LEAF);

    // WHEN
    const marked = treeAfter(tree, [{ kind: "delete", key: 20 }]);
    const purged = treeAfter(marked, [{ kind: "purge" }]);

    // THEN
    expect(leavesOf(marked)).toEqual([[10, 20, 30, 40]]);
    expect(leavesOf(purged)).toEqual([[10, 30, 40]]);
  });

  it("merges into the left sibling, and lowers the tree on the next purge", () => {
    // GIVEN
    const tree = treeAfter(emptyTree, [
      ...inserts(10, 20, 30, 40, 50, 60),
      { kind: "delete", key: 40 },
      { kind: "purge" },
    ]);

    // WHEN
    const merged = treeAfter(tree, [{ kind: "delete", key: 60 }, { kind: "purge" }]);
    const alone = treeAfter(merged, [{ kind: "delete", key: 10 }, { kind: "purge" }]);
    const lowered = treeAfter(alone, [{ kind: "delete", key: 20 }, { kind: "purge" }]);

    // THEN
    expect([leavesOf(merged), heightOf(merged)]).toEqual([[[10], [20, 30, 50]], 2]);
    expect([leavesOf(alone), heightOf(alone)]).toEqual([[[20, 30, 50]], 2]);
    expect([leavesOf(lowered), heightOf(lowered)]).toEqual([[[30, 50]], 1]);
  });

  it("leaves a leaf under half of its cells when neither sibling has room for its records", () => {
    // GIVEN
    const wide = (key: number): Operation => ({ kind: "insert", key, size: 2 });
    const tree = treeAfter(emptyTree, [
      ...[10, 20, 30].map(wide),
      ...inserts(40, 50),
      ...[60, 70].map(wide),
      { kind: "delete", key: 40 },
    ]);

    // WHEN
    const step = stepOf(tree, { kind: "purge" });

    // THEN
    const named = step.frames.flatMap(({ rules = [] }) => rules.map(({ rule }) => rule));
    expect(leavesOf(step.after)).toEqual([[10], [20, 30], [50], [60, 70]]);
    expect(named.filter((rule) => rule === "merge-needs-fit")).toHaveLength(2);
    expect(named).toEqual(expect.arrayContaining(["underflow", "merge-threshold", "can-merge", "no-redistribute"]));
    holdsAll(step);
  });

  it("leaves a record that an insert used again when a purge comes for its old delete mark, and takes it out for the next mark", () => {
    // GIVEN
    const tree = treeAfter(emptyTree, [
      ...FULL_LEAF,
      { kind: "delete", key: 20 },
      { kind: "insert", key: 20 },
      { kind: "delete", key: 20 },
    ]);

    // WHEN
    const first = stepOf(tree, { kind: "purge" });
    const second = stepOf(first.after, { kind: "purge" });

    // THEN
    const judged = (frames: typeof first.frames) =>
      frames.flatMap(({ rules = [] }) => rules.filter(({ rule }) => rule === "purge-unchanged-only"));
    expect(leavesOf(first.after)).toEqual([[10, 20, 30, 40]]);
    expect(judged(first.frames)).toEqual([{ rule: "purge-unchanged-only", part: "otherwise" }]);
    expect(first.frames.at(-1)?.result).toBe("20 のレコードは、削除マークの後に変更されているので、消さなかった");
    expect(leavesOf(second.after)).toEqual([[10, 30, 40]]);
    expect(judged(second.frames)).toEqual([{ rule: "purge-unchanged-only", part: "cases.1" }]);
    holdsAll(first);
    holdsAll(second);
  });

  it("comes once for each delete mark that inserts took off one record, and leaves the record each time", () => {
    // GIVEN
    const again: Operation[] = [
      { kind: "delete", key: 20 },
      { kind: "insert", key: 20 },
    ];
    const tree = treeAfter(emptyTree, [...FULL_LEAF, ...again, ...again]);

    // WHEN
    const first = stepOf(tree, { kind: "purge" });
    const second = stepOf(first.after, { kind: "purge" });
    const third = stepOf(second.after, { kind: "purge" });

    // THEN
    expect([tree, first.after, second.after].map((one) => marksOf(one).length)).toEqual([2, 1, 0]);
    expect(leavesOf(second.after)).toEqual([[10, 20, 30, 40]]);
    expect(third.frames.at(-1)?.result).toBe("削除マークの付いたレコードは無い");
    holdsAll(first);
    holdsAll(second);
    holdsAll(third);
  });

  it("keeps the delete mark that an insert took off a record when the tree gets lower", () => {
    // GIVEN
    const tree = treeAfter(emptyTree, [
      ...inserts(10, 20, 30, 40, 50, 60),
      ...[40, 60, 10].flatMap((key): Operation[] => [{ kind: "delete", key }, { kind: "purge" }]),
      { kind: "delete", key: 30 },
      { kind: "insert", key: 30 },
    ]);

    // WHEN
    const step = stepOf(tree, { kind: "rollback", key: 20 });

    // THEN
    expect([leavesOf(tree), heightOf(tree)]).toEqual([[[20, 30, 50]], 2]);
    expect([leavesOf(step.after), heightOf(step.after)]).toEqual([[[30, 50]], 1]);
    expect(marksOf(step.after)).toEqual([{ key: 30, order: 1, isTakenOff: true }]);
    holdsAll(step);
  });

  it("takes the record of an insert out for its rollback, and frees the leaf that the record leaves empty", () => {
    // GIVEN
    const tree = treeAfter(emptyTree, inserts(...tens(5)));

    // WHEN
    const step = stepOf(tree, { kind: "rollback", key: 10 });

    // THEN
    const named = step.frames.flatMap(({ rules = [] }) => rules.map(({ rule }) => rule));
    expect(leavesOf(tree)).toEqual([[10], [20, 30, 40], [50]]);
    expect(leavesOf(step.after)).toEqual([[20, 30, 40], [50]]);
    expect(named).toContain("rollback-delete");
    expect(named).not.toContain("purge-unchanged-only");
    expect(step.frames.some((frame) => passes(frame, "free-node"))).toBe(true);
    holdsAll(step);
  });

  it.each([
    { name: "no record has the key", key: 25, result: "25 のレコードは無いので、何もロールバックしていない" },
    { name: "the record has a delete mark", key: 30, result: "30 のレコードは無いので、何もロールバックしていない" },
    {
      name: "the insert used a record with a delete mark again",
      key: 20,
      result:
        "20 のレコードは、削除マークの付いたレコードをもう一度使ったもの。この画面は、その挿入のロールバックを扱わない",
    },
  ])("leaves the tree as it is for a rollback when $name", ({ key, result }) => {
    // GIVEN
    const tree = treeAfter(emptyTree, [
      ...FULL_LEAF,
      { kind: "delete", key: 20 },
      { kind: "insert", key: 20 },
      { kind: "delete", key: 30 },
    ]);

    // WHEN
    const step = stepOf(tree, { kind: "rollback", key });

    // THEN
    expect(step.after).toEqual(tree);
    expect(step.frames.at(-1)?.result).toBe(result);
    holdsAll(step);
  });

  it.each([
    { name: "a key in the leaf the search reaches", key: 40, result: "40 のレコード (値1)" },
    {
      name: "a key first in its leaf, which the search reaches from the left",
      key: 50,
      result: "50 のレコード (値1)",
    },
    { name: "a key between two records", key: 55, result: "55 のレコードは無い" },
    { name: "a key above all records", key: 70, result: "70 のレコードは無い" },
    { name: "a key with a delete mark", key: 30, result: "30 のレコードは無い" },
  ])("finds only the record whose key is equal: $name", ({ key, result }) => {
    // GIVEN
    const tree = treeAfter(emptyTree, [...inserts(10, 20, 30, 40, 50, 60), { kind: "delete", key: 30 }]);

    // WHEN
    const frames = run(tree, { kind: "search", key });

    // THEN
    expect(frames.at(-1)?.result).toBe(result);
  });

  it("returns the records without a delete mark in the order of their keys", () => {
    // GIVEN
    const tree = treeAfter(emptyTree, [...inserts(10, 20, 30, 40, 50, 60), { kind: "delete", key: 50 }]);

    // WHEN
    const frames = run(tree, { kind: "scan", key: 25 });

    // THEN
    expect(frames.at(-1)?.output).toEqual([30, 40, 60]);
  });

  it.each([
    { name: "a range inside one leaf", key: 25, to: 40, result: "2 行" },
    { name: "a range without a record", key: 21, to: 29, result: "1 行" },
    { name: "a range above all records", key: 170, to: 180, result: "1 行" },
    { name: "a range over two leaves", key: 30, to: 60, result: "4 行" },
    { name: "a range with one page between its ends", key: 30, to: 100, result: "8 行" },
    // 4 records of the level above lead to the pages of the range. The pages of the ends have 0 + 2 records and the two
    // pages read have 6: 4 * 8 / 3 = 10, twice that is 20, and half of the 16 rows of the table is less
    { name: "a range with more pages between its ends", key: 15, to: 155, result: "約 8 行" },
  ])("estimates the rows of $name", ({ key, to, result }) => {
    // GIVEN
    const tree = treeAfter(emptyTree, inserts(...tens(16)));

    // WHEN
    const frames = run(tree, { kind: "estimate", key, to });

    // THEN
    expect(frames.at(-1)?.result).toBe(result);
  });

  it("limits an estimate by the rows of the table when half of them is zero", () => {
    // GIVEN
    const deletes = tens(15).map((key): Operation => ({ kind: "delete", key }));
    const tree = treeAfter(emptyTree, [...inserts(...tens(16)), ...deletes]);

    // WHEN
    const step = stepOf(tree, { kind: "estimate", key: 15, to: 155 });

    // THEN
    holdsAll(step);
    expect(step.frames.at(-1)?.result).toBe("約 1 行");
    // A limit of zero would give one row too, but only by the rule that an estimate has one row at least
    expect(step.frames.some((frame) => passes(frame, "return-one"))).toBe(false);
    expect(step.frames.flatMap(({ rules = [] }) => rules)).toContainEqual({
      rule: "estimate-upper-limit",
      part: "cases.1",
    });
  });

  it("searches again by the key when a record leaves the saved page during a backward scan", () => {
    // GIVEN
    const tree = treeAfter(emptyTree, [...inserts(...tens(13)), { kind: "delete", key: 120 }]);

    // WHEN
    const frames = run(tree, { kind: "scan", key: 130, isBackward: true, interrupt: { kind: "purge" } });

    // THEN
    expect(frames.some((frame) => passes(frame, "search-again"))).toBe(true);
    expect(frames.at(-1)?.output).toEqual([130, 110, 100, 90, 80, 70, 60, 50, 40, 30, 20, 10]);
  });

  it.each<{ name: string; operations: Operation[]; interrupt: Operation; part: string }>([
    {
      name: "a reorganization",
      operations: [
        ...inserts(8, 10),
        { kind: "delete", key: 10 },
        { kind: "insert", key: 20, size: 2 },
        { kind: "purge" },
      ],
      interrupt: { kind: "insert", key: 15, size: 2 },
      part: "rows.ページを作り直す (再編成を含む)",
    },
    {
      name: "a split",
      operations: [
        ...inserts(2, 1),
        { kind: "insert", key: 12, size: 2 },
        { kind: "delete", key: 2 },
        ...inserts(8),
        { kind: "purge" },
      ],
      interrupt: { kind: "insert", key: 4, size: 2 },
      part: "rows.レコードを消す",
    },
  ])(
    "names $name of the saved page and no move from the left when an insert puts a record before its first one",
    (example) => {
      // GIVEN
      const { operations, interrupt, part } = example;
      const tree = treeAfter(emptyTree, operations);

      // WHEN
      const step = stepOf(tree, { kind: "scan", key: 20, isBackward: true, interrupt });

      // THEN
      holdsAll(step);
      const frame = step.frames.find(({ rules = [] }) =>
        rules.some(({ rule }) => rule === "scan-backward-count-changed"),
      );
      expect(frame?.rules).toContainEqual({ rule: "page-modify-count", part });
    },
  );

  it("names a reorganization of the saved page when an update of a key only marks the old record as deleted", () => {
    // GIVEN
    const tree = treeAfter(emptyTree, [...inserts(39, 1), { kind: "insert", key: 37, size: 2 }, ...inserts(2)]);
    const interrupt: Operation = { kind: "rekey", key: 37, to: 38 };

    // WHEN
    const step = stepOf(tree, { kind: "scan", key: 37, isBackward: true, interrupt });

    // THEN
    holdsAll(step);
    const frame = step.frames.find(({ rules = [] }) =>
      rules.some(({ rule }) => rule === "scan-backward-count-changed"),
    );
    expect(frame?.rules).toContainEqual({ rule: "page-modify-count", part: "rows.ページを作り直す (再編成を含む)" });
  });

  it("keeps the saved position from before a backward scan lets go of its latches until it has restored it", () => {
    // GIVEN
    const tree = treeAfter(emptyTree, inserts(10, 20, 30, 40, 50));

    // WHEN
    const frames = run(tree, { kind: "scan", key: 50, isBackward: true });

    // THEN
    const kept = frames.filter(({ saved }) => saved !== undefined);
    const leaf = tree.nodes.find(({ id }) => id === kept[0].saved?.node);
    expect(kept[0].saved).toEqual({
      node: leaf?.id,
      page: leaf?.page,
      before: leaf?.records[0].key,
      modified: leaf?.modified,
    });
    expect(passes(kept[0], "save")).toBe(true);
    expect(kept.some((frame) => passes(frame, "return-cursor"))).toBe(true);
    expect(frames.at(-1)?.saved).toBeUndefined();
  });

  it("reads the records that a merge moves into the saved page during a backward scan", () => {
    // GIVEN
    const tree = treeAfter(emptyTree, [...inserts(1, 3), { kind: "delete", key: 1 }, ...inserts(4, 2, 5)]);

    // WHEN
    const frames = run(tree, { kind: "scan", key: 3, isBackward: true, interrupt: { kind: "purge" } });

    // THEN
    expect(leavesOf(tree)).toEqual([
      [1, 2],
      [3, 4, 5],
    ]);
    expect(leavesOf(frames.at(-1)?.tree ?? tree)).toEqual([[2, 3, 4, 5]]);
    expect(frames.at(-1)?.output).toEqual([3, 2]);
  });

  it("reads the records of a leaf that comes between the two leaves before a backward scan latches them", () => {
    // GIVEN
    const tree = treeAfter(emptyTree, inserts(...tens(11), 55));
    const interrupt: Operation = { kind: "insert", key: 65 };

    // WHEN
    const frames = run(tree, { kind: "scan", key: 90, isBackward: true, interrupt, isLate: true });

    // THEN
    expect(leavesOf(tree)).toContainEqual([50, 55, 60, 70]);
    expect(leavesOf(treeAfter(tree, [interrupt])).length).toBe(leavesOf(tree).length + 1);
    expect(frames.at(-1)?.output).toEqual([90, 80, 70, 65, 60, 55, 50, 40, 30, 20, 10]);
  });

  it("leaves the tree as it was when the new key of an update is taken", () => {
    // GIVEN
    const tree = treeAfter(emptyTree, FULL_LEAF);

    // WHEN
    const after = treeAfter(tree, [{ kind: "rekey", key: 10, to: 40 }]);

    // THEN
    expect(after).toEqual(tree);
  });

  it("holds every property after any series of operations", async () => {
    await fc.assert(
      // GIVEN
      fc.property(series, anyKey, (operations, key) => {
        let tree = emptyTree;
        for (const operation of operations) {
          // WHEN
          const step = stepOf(tree, operation);

          // THEN
          holdsAll(step);
          holdsAll(stepOf(tree, { kind: "search", key }));
          holdsAll(stepOf(tree, { kind: "scan", key }));
          holdsAll(stepOf(tree, { kind: "scan", key, isBackward: true }));
          holdsAll(stepOf(tree, { kind: "scan", key, isBackward: true, interrupt: operation }));
          holdsAll(stepOf(tree, { kind: "scan", key, isBackward: true, interrupt: operation, isLate: true }));
          // The keys of a tree are spread evenly, so a range from a key on gets each number of pages
          holdsAll(stepOf(tree, { kind: "estimate", key, to: MAX_KEY }));
          if ("key" in operation && operation.key >= key)
            holdsAll(stepOf(tree, { kind: "estimate", key, to: operation.key }));
          tree = step.after;
        }
      }),
      { numRuns: 200 },
    );
  }, 300_000);

  it("keeps the last insert of a branch node whose first record becomes the smallest one", () => {
    // GIVEN
    const operations: Operation[] = [
      ...inserts(...tens(36), 390, 400, 366, 165, 263, 267),
      ...tens(16).flatMap((key): Operation[] => [{ kind: "delete", key }, { kind: "purge" }]),
    ];

    // WHEN
    const tree = treeAfter(emptyTree, operations);

    // THEN
    expect(levelOf(tree, 1)[0].lastInsert?.key).toBe("min");
    expect(problemsOf(tree)).toEqual([]);
  });

  it("passes every step of the flows of the model, and every answer that leads on", async () => {
    // GIVEN
    const flows = Object.entries(btreeModel.flows).filter(([flow]) => !flow.startsWith("node-"));
    const expected = flows.flatMap(([flow, { steps }]) =>
      Object.entries(steps).flatMap(([step, { kind }]) =>
        kind === "decision" ? [`${flow}.${step}:yes`, `${flow}.${step}:no`] : [`${flow}.${step}`],
      ),
    );
    // Random series seldom shrink the only record of a tree, which has nothing to merge with
    const shrinksOnly: Operation[] = [
      { kind: "insert", key: 1, size: 2 },
      { kind: "update", key: 1, size: 1 },
    ];
    const samples = [shrinksOnly, ...(await fc.sample(series, { seed: 1, numRuns: 300 }))];

    // WHEN
    const passed = new Set<string>();
    for (const operations of samples) {
      let tree = emptyTree;
      for (const operation of operations) {
        const key = "key" in operation ? operation.key : 1;
        const reads: Operation[] = [
          { kind: "search", key },
          { kind: "scan", key },
          { kind: "scan", key: MAX_KEY, isBackward: true, interrupt: operation },
          { kind: "scan", key: MAX_KEY, isBackward: true, interrupt: operation, isLate: true },
          { kind: "estimate", key: 1, to: key },
        ];
        const step = stepOf(tree, operation);
        const frames = [...step.frames, ...reads.flatMap((read) => run(tree, read))];
        for (const { flow, step: id, answer } of frames.flatMap(({ path }) => path))
          passed.add(answer === undefined ? `${flow}.${id}` : `${flow}.${id}:${answer}`);
        tree = step.after;
      }
    }

    // THEN
    // A restore cannot take the latch of the saved block at once only while another operation holds it, and in the
    // simulation the other operation has ended before a scan restores its position. An update keeps the latch of the tree
    // to the end only while an INPLACE rebuild of the table is going on, which the simulation does not have
    expect(expected.filter((step) => !passed.has(step))).toEqual([
      "restore-position.latch-saved-block:no",
      "update.release-condition:no",
    ]);
  }, 60_000);

  it("passes each edge that the model does not have", async () => {
    // GIVEN
    const samples = await fc.sample(series, { seed: 1, numRuns: 2000 });

    // WHEN
    const missing = samples.flatMap((operations, at) => {
      let tree = emptyTree;
      // The first samples already pass all edges of an interrupted scan, which takes as long as many operations
      const isScanned = at < 50;
      return operations.flatMap((operation) => {
        const { frames, after } = stepOf(tree, operation);
        const scan: Operation = { kind: "scan", key: MAX_KEY, isBackward: true, interrupt: operation };
        const scans = isScanned ? [scan, { ...scan, isLate: true }] : [];
        const scanned = scans.flatMap((one) => missingEdges(run(tree, one)));
        tree = after;
        return [...missingEdges(frames), ...scanned];
      });
    });

    // THEN
    expect([...new Set(missing)].sort()).toEqual(EDGES_NOT_IN_MODEL);
  }, 60_000);
});
