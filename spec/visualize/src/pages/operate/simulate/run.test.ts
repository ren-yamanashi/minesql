import { isDeepStrictEqual } from "node:util";
import * as fc from "fast-check";
import { describe, expect, it } from "vite-plus/test";
import { btreeModel } from "../../../model/model";
import { ruleTitle } from "../rule-title";
import { isInModel, missingEdges } from "../testing/model-checks";
import { findNode, type Key, sizeOf, type Tree, type TreeNode, type TreeRecord } from "../tree";
import { levelOf, rank } from "./edit";
import { emptyTree, type Operation, run, treeAfter } from "./run";
import { type Frame, TREE } from "./trace";

const inserts = (...keys: number[]): Operation[] => keys.map((key) => ({ kind: "insert", key }));

const leavesOf = (tree: Tree): Key[][] => levelOf(tree, 0).map((node) => node.records.map((record) => record.key));

const heightOf = (tree: Tree): number => findNode(tree, tree.root).level + 1;

const cellsOf = (records: readonly TreeRecord[]): number =>
  records.reduce((cells, record) => cells + sizeOf(record), 0);

const keysOf = (records: readonly TreeRecord[]): Key[] => records.map(({ key }) => key);

/** Whether the first place of a removed record, or the area no record has used, takes the cells. */
function takesAsIs({ capacity }: Tree, { records, holes, lost }: TreeNode, size: number): boolean {
  const unused = capacity - cellsOf(records) - lost - holes.reduce((cells, hole) => cells + hole, 0);
  return unused >= size || (holes.length > 0 && holes[0] >= size);
}

/** What breaks the shape of a B+Tree, or nothing. */
function problemsOf(tree: Tree): string[] {
  const problems: string[] = [];
  const visit = (id: string, low: number, high: number): void => {
    const node = findNode(tree, id);
    const keys = node.records.map((record) => rank(record.key));
    if (keys.some((key, at) => at > 0 && key <= keys[at - 1])) problems.push(`${id} is not in order`);
    if (keys.some((key) => key < low || key >= high)) problems.push(`${id} has a key out of its range`);
    const removed = node.holes.reduce((cells, hole) => cells + hole, node.lost);
    if (cellsOf(node.records) + removed > tree.capacity) problems.push(`${id} has too many records`);
    if (node.lost < 0 || node.holes.some((hole) => hole <= 0)) problems.push(`${id} has a place without a size`);
    if (keys.length === 0 && id !== tree.root) problems.push(`${id} is empty`);
    if (node.modified < 1) problems.push(`${id} does not count that its page was created`);
    if (node.lastInsert !== undefined && !keys.includes(rank(node.lastInsert.key)))
      problems.push(`${id} does not have its last insert`);
    node.records.forEach(({ child }, at) => {
      if ((child !== undefined) !== node.level > 0) problems.push(`${id} mixes the kinds of records`);
      if (child === undefined) return;
      if (findNode(tree, child).level !== node.level - 1) problems.push(`${child} is on a wrong level`);
      visit(child, keys[at], keys[at + 1] ?? high);
    });
  };
  visit(tree.root, Number.NEGATIVE_INFINITY, Number.POSITIVE_INFINITY);
  for (let level = 0; level < heightOf(tree); level += 1) {
    const nodes = levelOf(tree, level);
    nodes.forEach((node, at) => {
      if (node.next !== nodes[at + 1]?.id) problems.push(`${node.id} has a wrong link`);
    });
    if (level > 0 && nodes[0].records[0].key !== "min") problems.push(`level ${level} has no smallest record`);
    const pointed = tree.nodes.flatMap((node) => node.records.flatMap(({ child }) => child ?? []));
    if (level < heightOf(tree) - 1 && nodes.some((node) => pointed.filter((id) => id === node.id).length !== 1))
      problems.push(`level ${level} has a node without one parent`);
  }
  return problems;
}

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

const recordsOf = (tree: Tree): TreeRecord[] => levelOf(tree, 0).flatMap((node) => node.records);

type Content = { value?: number; size: number };

/** The keys with the values and the sizes a reader finds in the tree. */
const contentOf = (tree: Tree): [Key, Content][] =>
  recordsOf(tree).flatMap((record): [Key, Content][] =>
    record.deleted === undefined ? [[record.key, { value: record.value, size: sizeOf(record) }]] : [],
  );

const passes = (frame: Frame, step: string): boolean => frame.path.some((visit) => visit.step === step);

/** The operations that leave the tree as it is. */
const READS: Operation["kind"][] = ["search", "scan", "estimate"];

const isBackward = (operation: Operation): boolean => operation.kind === "scan" && operation.isBackward === true;

/** The operation that changed the tree during a scan, which none does when the scan stays in one leaf. */
const interruptOf = ({ operation, frames }: Pick<Step, "operation" | "frames">): Operation | undefined =>
  operation.kind === "scan" && frames.some(({ isByOther }) => isByOther) ? operation.interrupt : undefined;

/** The frame that puts the cursor in the leaf the search reaches. */
const placingOf = (frames: Frame[]): Frame | undefined => frames.find((frame) => passes(frame, "place"));

/** Builds an assertion only for values that differ, because building one for each step takes half of the time. */
function expectEqual(actual: unknown, expected: unknown): void {
  if (!isDeepStrictEqual(actual, expected)) expect(actual).toEqual(expected);
}

type Step = { before: Tree; operation: Operation; frames: Frame[]; after: Tree };

function stepOf(before: Tree, operation: Operation): Step {
  const frames = run(before, operation);
  return { before, operation, frames, after: frames[frames.length - 1].tree };
}

/** The records a full node and its new right or left node hold after the split, as the specification puts them. */
function splitBySpecification(keys: Key[], last: Key | undefined, added: Key): { side: string; halves: Key[][] } {
  const smaller = keys.filter((key) => rank(key) < rank(added));
  const larger = keys.slice(smaller.length);
  const followsLast = last !== undefined && smaller.at(-1) === last;
  const precedesLast = last !== undefined && larger[0] === last;
  if (followsLast && larger.length < 2) return { side: "right", halves: [smaller, [added, ...larger]] };

  let firstOfRight = keys[Math.floor((keys.length + 2) / 2) - 1];
  if (followsLast) firstOfRight = larger[1];
  if (precedesLast) firstOfRight = smaller.length >= 2 ? smaller[smaller.length - 1] : larger[0];
  const all = [...smaller, added, ...larger];
  // The new record goes by the first of the right node, which it is not yet part of
  const halves = [
    all.filter((key) => rank(key) < rank(firstOfRight)),
    all.filter((key) => rank(key) >= rank(firstOfRight)),
  ];
  return { side: precedesLast ? "left" : "right", halves };
}

/** The halves of the second split, which divides the total size of the records with the new one among them. */
function splitAgainBySpecification(records: TreeRecord[], added: TreeRecord): { side: string; halves: Key[][] } {
  const all = [...records, added].sort((a, b) => rank(a.key) - rank(b.key));
  const count = all.findIndex((_, at) => cellsOf(all.slice(0, at + 1)) >= cellsOf(all) / 2) + 1;
  return { side: "right", halves: [keysOf(all.slice(0, count)), keysOf(all.slice(count))] };
}

/** The leaves after the one at the index has got the records, with the merge the specification asks for. */
function mergeBySpecification(leaves: TreeRecord[][], at: number, rest: TreeRecord[], capacity: number): Key[][] {
  const replace = (from: number, count: number, ...by: TreeRecord[][]) =>
    leaves.toSpliced(from, count, ...by).map(keysOf);
  const fitsWith = (sibling: TreeRecord[] | undefined): sibling is TreeRecord[] =>
    sibling !== undefined && cellsOf(sibling) + cellsOf(rest) <= capacity;
  if (cellsOf(rest) >= capacity / 2) return replace(at, 1, rest);
  const left = leaves[at - 1];
  if (fitsWith(left)) return replace(at - 1, 2, [...left, ...rest]);
  const right = leaves[at + 1];
  if (fitsWith(right)) return replace(at, 2, [...rest, ...right]);
  return replace(at, 1, rest);
}

/** The keys of the leaves after the purge of the record marked first, as the specification puts them. */
function purgeBySpecification(tree: Tree): Key[][] {
  const leaves = levelOf(tree, 0).map(({ records }) => records);
  const marked = recordsOf(tree).filter((record) => record.deleted !== undefined);
  if (marked.length === 0) return leaves.map(keysOf);
  const first = marked.reduce((a, b) => ((a.deleted ?? 0) < (b.deleted ?? 0) ? a : b));
  const at = leaves.findIndex((records) => records.includes(first));
  const rest = leaves[at].filter((record) => record !== first);
  if (heightOf(tree) === 1) return [keysOf(rest)];
  if (rest.length === 0) return leaves.length === 1 ? [[]] : leaves.toSpliced(at, 1).map(keysOf);
  return mergeBySpecification(leaves, at, rest, tree.capacity);
}

/** The rows from one key to the other, counted on each level from the pages between the two ways down. */
function estimateBySpecification(tree: Tree, from: number, to: number): { result: number; isExact: boolean } {
  let above = 0;
  let isExact = true;
  let [lowerId, upperId] = [tree.root, tree.root];
  for (let level = heightOf(tree) - 1; level >= 0; level -= 1) {
    const nodes = levelOf(tree, level);
    const [lower, upper] = [findNode(tree, lowerId), findNode(tree, upperId)];
    // The records strictly between the two cursors, where a branch node counts by the pages below it
    const isAfter = ({ key }: TreeRecord) => (level > 0 ? rank(key) >= from : rank(key) > (cursor ?? Infinity));
    const cursor = lower.records.map(({ key }) => rank(key)).find((key) => key >= from);
    const lastOfUpper = upper.records.findLast(({ key }) => rank(key) <= to);
    const isBefore = (record: TreeRecord) => (level > 0 ? record !== lastOfUpper : true) && rank(record.key) <= to;
    const between = nodes.slice(nodes.indexOf(lower) + 1, nodes.indexOf(upper));
    const read = between.slice(0, 2);
    const ends = lower === upper ? [lower] : [lower, upper];
    const inEnds = ends.flatMap(({ id, records }) =>
      records.filter(
        (record) => (id === lowerId ? isAfter(record) : true) && (id === upperId ? isBefore(record) : true),
      ),
    ).length;
    const rows = inEnds + read.reduce((sum, { records }) => sum + records.length, 0);
    isExact = between.length < 2;
    above = isExact ? rows : Math.floor((above * rows) / 3);
    if (level > 0) {
      lowerId = lower.records.findLast(({ key }) => rank(key) < from)?.child ?? "";
      upperId = lastOfUpper?.child ?? "";
    } else if (isExact) above += cursor !== undefined && cursor <= to ? 1 : 0;
  }
  if (isExact) return { result: Math.max(above, 1), isExact };
  const total = contentOf(tree).length;
  return { result: Math.max(Math.min(above * 2, Math.floor(total / 2) || total), 1), isExact };
}

/** What holds for each operation on each tree. */
const PROPERTIES: Record<string, (step: Step) => void> = {
  "keeps the shape of a B+Tree": ({ after }) => {
    expectEqual(problemsOf(after), []);
  },

  "keeps the page number of the root node": ({ before, after }) => {
    expectEqual(findNode(after, after.root).page, findNode(before, before.root).page);
  },

  "changes the records as an ordered map does": ({ before, operation, after }) => {
    // Another property compares the whole tree for these
    if (READS.includes(operation.kind)) return;
    const map = new Map(contentOf(before));
    const old = "key" in operation ? map.get(operation.key) : undefined;
    const updated = { value: (old?.value ?? 0) + 1, size: old?.size ?? 1 };
    if (operation.kind === "insert" && old === undefined)
      map.set(operation.key, { value: 1, size: operation.size ?? 1 });
    if (operation.kind === "delete") map.delete(operation.key);
    if (operation.kind === "update" && old !== undefined)
      map.set(operation.key, { ...updated, size: operation.size ?? old.size });
    if (operation.kind === "rekey" && old !== undefined) {
      if (operation.key === operation.to) map.set(operation.key, updated);
      else if (!map.has(operation.to)) {
        map.delete(operation.key);
        map.set(operation.to, old);
      }
    }
    expect(contentOf(after)).toEqual([...map].sort(([a], [b]) => rank(a) - rank(b)));
  },

  "leaves the tree as it is when it only reads or finds the key taken": ({ before, operation, frames, after }) => {
    const isTaken = (key: number) => contentOf(before).some(([one]) => one === key);
    const isRefused =
      (operation.kind === "insert" && isTaken(operation.key)) ||
      (operation.kind === "rekey" && operation.key !== operation.to && isTaken(operation.to));
    const interrupted = interruptOf({ operation, frames });
    if (interrupted !== undefined) expect(after).toEqual(treeAfter(before, [interrupted]));
    else if (READS.includes(operation.kind) || isRefused) expectEqual(after, before);
  },

  "puts the cursor of a search on the first record not smaller than the key": ({ before, operation, frames }) => {
    if (operation.kind !== "search") return;
    const cursor = frames.findLast((frame) => frame.path.length > 0)?.focus?.records;
    const expected = recordsOf(before).find((record) => rank(record.key) >= operation.key);
    expect(cursor?.keys).toEqual(expected === undefined ? undefined : [expected.key]);
    const isFound = expected?.key === operation.key && expected.deleted === undefined;
    expect(frames.at(-1)?.result).toBe(`${operation.key} のレコード${isFound ? ` (値${expected.value})` : "は無い"}`);
  },

  "puts the cursor of an insert on the last record not larger than the key": ({ before, operation, frames }) => {
    if (operation.kind !== "insert") return;
    const { nodes = [], records } = placingOf(frames)?.focus ?? {};
    const leaf = findNode(before, nodes[0]);
    expect(leaf.level).toBe(0);
    const inLeaf = leaf.records.findLast((record) => rank(record.key) <= operation.key);
    expect(records?.keys).toEqual(inLeaf === undefined ? undefined : [inLeaf.key]);
    // On the infimum, the record before the cursor is the last one of the leaf on the left
    const inTree = recordsOf(before).findLast((record) => rank(record.key) <= operation.key);
    const left = levelOf(before, 0).find((node) => node.next === leaf.id);
    expect(inTree).toEqual(inLeaf ?? left?.records.at(-1));
  },

  "goes down from the root one node at a time, by the key it shows as chosen": ({ before, operation, frames }) => {
    if (operation.kind === "purge" || operation.kind === "rekey") return;
    let id = before.root;
    const isByLE = operation.kind === "insert" || isBackward(operation);
    // A backward scan can go down a second time, after its first way down has placed the cursor
    const placing = frames.findIndex((frame) => passes(frame, "place"));
    const choices = frames.slice(0, placing).filter((frame) => passes(frame, "linear"));
    const fits = (key: Key) => (isByLE ? rank(key) <= operation.key : rank(key) < operation.key);
    const expected = Array.from({ length: heightOf(before) - 1 }, () => {
      const chosen = findNode(before, id).records.findLast((record) => fits(record.key));
      const nodes = [id];
      id = chosen?.child ?? "";
      return { nodes, keys: [chosen?.key], via: [id] };
    });
    const shown = choices.map(({ focus }) => ({ nodes: focus?.nodes, keys: focus?.records?.keys, via: focus?.via }));
    expectEqual({ shown, leaf: frames[placing]?.focus?.nodes }, { shown: expected, leaf: [id] });
  },

  "returns from a scan the records from the key on": ({ before, operation, frames }) => {
    if (operation.kind !== "scan" || operation.interrupt !== undefined) return;
    const keys = contentOf(before).map(([key]) => key);
    const expected = operation.isBackward
      ? keys.filter((key) => rank(key) <= operation.key).reverse()
      : keys.filter((key) => rank(key) >= operation.key);
    expect(frames.at(-1)?.output).toEqual(expected);
  },

  "returns from an interrupted scan each record that is there all the time, once and in order": ({
    before,
    operation,
    frames,
  }) => {
    const other = interruptOf({ operation, frames });
    if (operation.kind !== "scan" || other === undefined) return;
    const output = frames.at(-1)?.output ?? [];
    const inRange = (tree: Tree) => contentOf(tree).flatMap(([key]) => (rank(key) <= operation.key ? [key] : []));
    const later = inRange(treeAfter(before, [other]));
    const always = inRange(before).filter((key) => later.includes(key));
    expect(output).toEqual([...new Set(output)].sort((a, b) => b - a));
    expect([...inRange(before), ...later]).toEqual(expect.arrayContaining([...output]));
    expect(always.filter((key) => !output.includes(Number(key)))).toEqual([]);
  },

  "counts the rows of a range that needs few pages, and estimates those of a longer one": ({
    before,
    operation,
    frames,
  }) => {
    if (operation.kind !== "estimate") return;
    const { result, isExact } = estimateBySpecification(before, operation.key, operation.to);
    expect(frames.at(-1)?.result).toBe(`${isExact ? "" : "約 "}${result} 行`);
    if (!isExact) return;
    const inRange = recordsOf(before).filter(({ key }) => rank(key) >= operation.key && rank(key) <= operation.to);
    expect(result).toBe(Math.max(inRange.length, 1));
  },

  "takes the page latches of the leaves from left to right": ({ frames }) => {
    const isInOrder = ({ tree, latches }: Frame, at: number): boolean => {
      const held = frames[at - 1]?.latches ?? [];
      const leaves = levelOf(tree, 0).map(({ id }) => id);
      const placesOf = (some: readonly { on: string }[]) =>
        some.map(({ on }) => leaves.indexOf(on)).filter((place) => place >= 0);
      const taken = placesOf(latches.filter((latch) => !held.includes(latch)));
      const kept = placesOf(latches.filter((latch) => held.includes(latch)));
      return taken.every((place) => kept.every((one) => one < place));
    };
    const isPessimistic = ({ latches }: Frame) => latches.some(({ on, mode }) => on === TREE && mode === "SX");
    expectEqual(
      frames.filter((frame, at) => !isPessimistic(frame) && !isInOrder(frame, at)),
      [],
    );
  },

  "goes on after the latches of two leaves only with an unchanged page whose left sibling is the leaf it read, and otherwise releases both and searches again":
    ({ frames }) => {
      const isAt = ({ path }: Frame, name: string) =>
        path.some(({ flow, step }) => flow === "scan-backward" && step === name);
      const verifies = ({ rules = [], path }: Frame) =>
        path.length === 0 && rules.some(({ rule }) => rule === "scan-backward-recheck-left");
      let read: string | undefined;
      frames.forEach((frame, at) => {
        const { saved, tree } = frame;
        const leaves = levelOf(tree, 0);
        const leftOf = (id: string) => leaves.find(({ next }) => next === id)?.id;
        if (saved === undefined) return;
        if (isAt(frame, "read-left")) read = leftOf(saved.node);
        if (!isAt(frame, "latch-current")) return;
        const latched = [saved.node, ...(read === undefined ? [] : [read])];
        const there = latched.filter((id) => leaves.some((leaf) => leaf.id === id));
        expectEqual(new Set(frame.latches.map(({ on }) => on)), new Set(there));
        const isSame = leaves.find(({ id }) => id === saved.node)?.modified === saved.modified;
        const isSibling = isSame && leftOf(saved.node) === read;
        const hasJudged = verifies(frames[at + 1]);
        expectEqual(hasJudged, isSame && !(isSibling && read === undefined));
        const next = frames[hasJudged ? at + 2 : at + 1];
        expectEqual(passes(next, "return-cursor"), isSibling);
        expectEqual(passes(next, "search-again"), !isSibling);
        if (!isSibling) expectEqual(next.latches, []);
      });
    },

  "reads the page number of the leaf on the left under the S latch of the saved leaf alone": ({ frames }) => {
    const isAt = ({ path }: Frame, name: string) =>
      path.some(({ flow, step }) => flow === "scan-backward" && step === name);
    frames.forEach((frame, at) => {
      const { saved } = frame;
      if (!isAt(frame, "commit") || saved === undefined) return;
      const later = frames.slice(at + 1);
      const latched = later.find((one) => isAt(one, "latch-saved"));
      const isLeaf = latched?.tree.nodes.some(({ id, level }) => id === saved.node && level === 0);
      expectEqual(
        latched?.latches.map(({ on, mode }) => [on, mode]),
        isLeaf ? [[saved.node, "S"]] : [],
      );
    });
  },

  "searches again without the latch of the leaf on the left when the modify count of the saved page has changed": ({
    frames,
  }) => {
    const isAt = ({ path }: Frame, name: string) =>
      path.some(({ flow, step }) => flow === "scan-backward" && step === name);
    frames.forEach((frame, at) => {
      const { saved } = frame;
      if (!isAt(frame, "commit") || saved === undefined) return;
      const later = frames.slice(at + 1);
      const end = later.findIndex((one) => isAt(one, "search-again") || isAt(one, "read-left"));
      const { tree } = later[end];
      const now = tree.nodes.find(({ id, level }) => id === saved.node && level === 0)?.modified;
      expectEqual(isAt(later[end], "search-again"), now !== saved.modified);
      if (now === saved.modified) return;
      const latches = later.slice(0, end + 1).flatMap((one) => one.latches);
      expectEqual(
        latches.filter(({ on, mode }) => on !== saved.node || mode !== "S"),
        [],
      );
      expectEqual(later[end].latches, []);
    });
  },

  "judges once more that no record has the key, after an insert searches again to split and before it reserves extents":
    ({ operation, frames }) => {
      const isAt = ({ path }: Frame, name: string) => path.some(({ flow, step }) => flow === "insert" && step === name);
      const placesOf = (holds: (frame: Frame) => boolean) => frames.flatMap((frame, at) => (holds(frame) ? [at] : []));
      const judges = placesOf(({ rules = [] }) => rules.some(({ rule }) => rule === "insert-equal-key-recheck"));
      const again = placesOf((frame) => isAt(frame, "pessimistic"));
      expectEqual(judges.length, again.length);
      if (again.length === 0) return;
      expectEqual(again.length, 1);
      const placed = frames.findIndex((frame, at) => at > again[0] && passes(frame, "place"));
      const reserved = frames.findIndex((frame) => isAt(frame, "reserve-extent"));
      expectEqual(placed > again[0] && judges[0] > placed && reserved > judges[0], true);
      const { tree } = frames[judges[0]];
      const leaf = findNode(tree, frames[placed].focus?.nodes?.[0] ?? "");
      const key = operation.kind === "rekey" ? operation.to : "key" in operation ? operation.key : undefined;
      expectEqual(leaf.level, 0);
      expectEqual(
        leaf.records.some((record) => record.key === key),
        false,
      );
    },

  "holds the X latch of each node it changes, and SX on the tree to split or merge": ({ before, frames }) => {
    frames.forEach(({ tree, latches, isByOther }, at) => {
      const old = at === 0 ? before : frames[at - 1].tree;
      if (isByOther) expect(latches).toEqual([]);
      if (tree === old || isByOther) return;
      const changed = tree.nodes
        .filter((node) => JSON.stringify(node) !== JSON.stringify(old.nodes.find(({ id }) => id === node.id)))
        .map(({ id }) => id);
      const isInLeaves =
        tree.nodes.length === old.nodes.length &&
        changed.every((id) => {
          const [now, then] = [findNode(tree, id), findNode(old, id)];
          return now.level === 0 && then.level === 0 && now.next === then.next;
        });
      // A change of the records of leaves without the latch of the tree takes the page latches in a frame before
      const held = frames[at - 1]?.latches ?? [];
      const treeMode = held.find(({ on }) => on === TREE)?.mode;
      if (!isInLeaves) expect(treeMode).toBe("SX");
      const pages = treeMode === "SX" ? latches : held;
      for (const id of changed) expect(pages).toContainEqual({ on: id, mode: "X" });
    });
  },

  "lets go of the tree before the end of a split or a merge as the specification says, and of no page latch": ({
    frames,
  }) => {
    const isTreeHeld = (at: number) => frames[at]?.latches.some(({ on, mode }) => on === TREE && mode === "SX");
    const early = frames.flatMap(({ latches }, at) =>
      isTreeHeld(at - 1) && !isTreeHeld(at) && latches.length > 0 ? [at] : [],
    );
    const isPessimistic = frames.some((_, at) => isTreeHeld(at));
    const isInSibling = frames.some(({ level, rules = [] }) =>
      rules.some(({ rule }) => level === 0 && rule === "insert-to-right-sibling-done"),
    );
    expectEqual(early.length, isPessimistic && !isInSibling ? 1 : 0);
    if (early.length === 0) return;

    const [at] = early;
    const kept = frames[at].latches;
    expectEqual(
      kept,
      frames[at - 1].latches.filter(({ on }) => on !== TREE),
    );
    const { tree } = frames[at];
    expectEqual(
      kept.some(({ on }) => on === tree.root),
      true,
    );
    const end = frames.findIndex(({ latches }, one) => one > at && latches.length === 0);
    for (const { latches } of frames.slice(at, end)) expectEqual(latches, kept);

    const splits = frames.flatMap((frame, one) => (frame.level === 0 && passes(frame, "create-node") ? [one] : []));
    const lastSplit = splits.at(-1);
    if (lastSplit === undefined) {
      // The merge is over, and nothing is left to change
      expectEqual(frames.at(-1)?.tree, tree);
      return;
    }
    // The new record fits after this split, and not after one before it
    expect(lastSplit).toBeLessThan(at);
    expectEqual(passes(frames[at + 1], "split"), true);
    expectEqual(
      frames.slice(at).some(({ rules = [] }) => rules.some(({ rule }) => rule === "split-retry")),
      false,
    );
  },

  "takes the page latches from the root down, and lets go of the branch nodes with the tree after it has the leaf": ({
    before,
    operation,
    frames,
  }) => {
    // A backward scan also latches the leaf on the left, which another property looks at, and an estimate reads
    // the pages between the ends of the range one by one
    if (isBackward(operation) || operation.kind === "estimate") return;
    // A split or a merge goes on without the latch of the tree, and ends with the release of all latches at once
    let isPessimistic = false;
    const isInOrder = ({ latches }: Frame, at: number): boolean => {
      const held = frames[at - 1]?.latches ?? [];
      const isTreeSX = latches.some(({ on, mode }) => on === TREE && mode === "SX");
      isPessimistic = isTreeSX || (isPessimistic && held.length > 0);
      if (isPessimistic) return true;
      const pages = latches.filter(({ on }) => on !== TREE);
      const taken = pages.filter((latch) => !held.includes(latch));
      const isOnBranch = ({ on }: { on: string }) => on !== TREE && findNode(before, on).level > 0;
      const isOnLeaf = ({ on }: { on: string }) => on !== TREE && findNode(before, on).level === 0;
      if (latches.filter(isOnLeaf).length > 2 || taken.length > 1) return false;
      const isTreeHeld = latches.some(({ on }) => on === TREE);
      if (!isTreeHeld && latches.some(isOnBranch)) return false;
      const isBranchReleased = held.some((latch) => isOnBranch(latch) && !latches.includes(latch));
      if (isBranchReleased && (isTreeHeld || !held.some(isOnLeaf))) return false;
      if (isTreeHeld && held.some(isOnLeaf)) return false;
      return taken.every(({ on, mode }) => {
        if (findNode(before, on).level > 0 && mode !== "S") return false;
        const from = held.findLast((latch) => latch.on !== TREE);
        if (from === undefined) return on === before.root;
        const parent = findNode(before, from.on);
        return parent.next === on || parent.records.some(({ child }) => child === on);
      });
    };
    expectEqual(
      frames.filter((frame, at) => !isInOrder(frame, at)),
      [],
    );
  },

  "goes down without a page latch before it splits or merges, to the leaf where it puts the cursor": ({ frames }) => {
    const way = frames.filter((frame) => passes(frame, "descend-unlatched"));
    if (way.length === 0) return;
    expectEqual(
      way.filter(({ latches }) => !isDeepStrictEqual(latches, [{ on: TREE, mode: "SX" }])),
      [],
    );
    const { tree } = way[0];
    const placing = frames.slice(frames.indexOf(way[0])).find((frame) => passes(frame, "place"));
    const passed = [...way.map(({ focus }) => focus?.nodes?.[0]), placing?.focus?.nodes?.[0]];
    expectEqual(passed[0], tree.root);
    expectEqual(
      way.map(({ focus }) => focus?.via?.[0]),
      passed.slice(1),
    );
    expectEqual(way.length, heightOf(tree) - 1);
  },

  "only takes S latches to read, and holds no latch at the end": ({ operation, frames }) => {
    const modes = frames.flatMap(({ latches }) => latches.map(({ mode }) => mode));
    if (READS.includes(operation.kind)) expectEqual(new Set(modes), new Set(["S"]));
    expectEqual(frames.at(-1)?.latches, []);
    expectEqual(typeof frames.at(-1)?.result, "string");
  },

  "puts the last insert of the nodes that records leave or enter where the specification says": ({
    before,
    frames,
  }) => {
    frames.forEach((frame, at) => {
      const old = at === 0 ? before : frames[at - 1].tree;
      const { tree, level, focus, rules = [] } = frame;
      const id = focus?.nodes?.[0] ?? "";
      if (passes(frame, "raise") || passes(frame, "lift")) expect(findNode(tree, id).lastInsert).toBeUndefined();
      if (passes(frame, "reorganize")) {
        const { records, lastInsert } = findNode(tree, id);
        expect(lastInsert?.key).toBe(records.at(-1)?.key);
      }
      if (passes(frame, "split")) {
        const nodes = levelOf(tree, level);
        const { records, lastInsert } = findNode(tree, id);
        const rest = nodes.find((node) =>
          old.nodes.some((one) => one.id === node.id && node.id !== id && one.records !== node.records),
        );
        if (records.length === 0 || rest === undefined) return;
        const isRight = nodes.findIndex((node) => node.id === id) > nodes.indexOf(rest);
        const direction = records.length > 1 ? "右" : "方向なし";
        expect(lastInsert).toEqual(isRight ? undefined : { key: records.at(-1)?.key, direction });
        expect(rest.lastInsert).toBeUndefined();
      }
      if (rules.some(({ rule }) => rule === "merge-left" || rule === "merge-right")) {
        const gone = levelOf(old, level).find((node) => !tree.nodes.some((one) => one.id === node.id));
        expect(findNode(tree, id).lastInsert?.key).toBe(gone?.records.at(-1)?.key);
      }
    });
  },

  "splits a leaf only when it takes the record neither as it is, nor packed, nor by its right sibling, or to split early":
    ({ before, operation, frames }) => {
      if (operation.kind !== "insert" || recordsOf(before).some(({ key }) => key === operation.key)) return;
      const { size = 1 } = operation;
      const leaf = findNode(before, placingOf(frames)?.focus?.nodes?.[0] ?? "");
      const right = leaf.next === undefined ? undefined : findNode(before, leaf.next);
      const isLast = leaf.records.every((record) => rank(record.key) < operation.key);
      const fitsRight = isLast && right !== undefined && takesAsIs(before, right, size);
      const cells = cellsOf(leaf.records) + size;
      const fitsPacked = cells <= before.capacity;
      const keys = keysOf(leaf.records);
      const place = keys.filter((key) => rank(key) < operation.key).length;
      const last = leaf.lastInsert?.key;
      const isNextToLast = last !== undefined && (keys[place - 1] === last || keys[place] === last);
      // An early split keeps a sixteenth of the page free
      const isEarly = keys.length >= 2 && cells + before.capacity / 16 > before.capacity && isNextToLast;
      const splits = frames.some((frame) => frame.level === 0 && passes(frame, "split-position"));
      const packs = frames.some((frame) => passes(frame, "reorganize"));
      expect({ splits, packs }).toEqual({
        splits: (!fitsPacked || isEarly) && !fitsRight,
        packs: fitsPacked && !isEarly && !takesAsIs(before, leaf, size),
      });
    },

  "updates in the mode the specification says, and splits or merges as it says": ({
    before,
    operation,
    frames,
    after,
  }) => {
    if (operation.kind !== "update" || operation.size === undefined) return;
    const { key, size, kind } = operation;
    const leaves = levelOf(before, 0).map(({ records }) => records);
    const at = leaves.findIndex((records) => records.some((one) => one.key === key && one.deleted === undefined));
    if (at < 0) return;
    const old = leaves[at].find((one) => one.key === key);
    const updated = leaves[at].map((one) => (one === old ? { ...one, size } : one));
    const used = cellsOf(updated);
    const isSameSize = old?.size === size;
    const isTooFull = leaves[at].length >= 2 && used > before.capacity;
    const isLarge = size >= before.capacity / 2;
    const isPessimistic = !isSameSize && (isLarge || used < before.capacity / 2 || isTooFull);
    const answers = new Map(
      frames.flatMap(({ path }) => path.flatMap(({ flow, step, answer }) => (flow === kind ? [[step, answer]] : []))),
    );
    expect(answers.get("same-size")).toBe(isSameSize ? "yes" : "no");
    expect(answers.get("must-switch")).toBe(isSameSize ? undefined : isPessimistic ? "yes" : "no");
    if (isTooFull) {
      expect(answers.get("fits")).toBe("no");
      return;
    }
    const isAlone = leaves.length === 1;
    const expected =
      isPessimistic && !isAlone ? mergeBySpecification(leaves, at, updated, before.capacity) : leaves.map(keysOf);
    expect(leavesOf(after)).toEqual(expected);
  },

  "splits a node where the specification says": ({ frames, after }) => {
    frames.forEach((frame, at) => {
      if (!passes(frame, "split-position")) return;
      const id = frame.focus?.cut?.node ?? "";
      const { records, lastInsert } = findNode(frame.tree, id);
      const split = frames.slice(at).find((one) => one.level === frame.level && passes(one, "split"));
      const nodes = levelOf(split?.tree ?? frame.tree, frame.level);
      const isOld = (one: string) => frame.tree.nodes.some((node) => node.id === one);
      const added = nodes.findIndex((node) => !isOld(node.id));
      const side = nodes[added - 1]?.id === id ? "right" : "left";
      const halves = (side === "right" ? [added - 1, added] : [added, added + 1]).map((one) =>
        keysOf(nodes[one].records),
      );
      const key = Number(frame.focus?.position?.label.split(" ")[0]);
      const record = frame.level > 0 ? { key } : recordsOf(after).find((one) => one.key === key);
      if (record === undefined) throw new Error(`no record of ${key} after the split`);
      const isSecond = frame.rules?.some(({ rule }) => rule === "split-retry");
      const expected = isSecond
        ? splitAgainBySpecification(records, record)
        : splitBySpecification(keysOf(records), lastInsert?.key, key);
      // The nodes are divided before the new record is in one of them
      const withoutNew = expected.halves.map((half) => half.filter((one) => one !== key));
      expect({ side, halves }).toEqual({ side: expected.side, halves: withoutNew });
    });
  },

  "splits a node for one record twice at most": ({ frames }) => {
    const seconds = frames.filter(
      (frame) => passes(frame, "split-position") && frame.rules?.some(({ rule }) => rule === "split-retry"),
    );
    const perLevel = Map.groupBy(seconds, ({ level }) => level);
    expectEqual(
      [...perLevel.values()].filter((one) => one.length > 1),
      [],
    );
  },

  "writes the new record into the half that the specification says": ({ frames }) => {
    frames.forEach((frame) => {
      if (!passes(frame, "write-after-split")) return;
      const written = findNode(frame.tree, frame.focus?.nodes?.[0] ?? "");
      const nodes = levelOf(frame.tree, frame.level);
      const right = nodes[nodes.indexOf(written) + 1];
      const key = written.lastInsert?.key ?? "min";
      expect(keysOf(written.records)).toContain(key);
      if (right !== undefined) expect(rank(key)).toBeLessThan(rank(right.records[0].key));
    });
  },

  "purges the record marked first, and merges leaves only when the specification says": ({
    before,
    operation,
    after,
  }) => {
    if (operation.kind === "purge") expect(leavesOf(after)).toEqual(purgeBySpecification(before));
  },

  "follows the edges of the flows of the model, and names rules the model has": ({ frames }) => {
    expectEqual(
      missingEdges(frames).filter((edge) => !EDGES_NOT_IN_MODEL.includes(edge)),
      [],
    );
    const refs = frames.flatMap(({ rules = [] }) => rules);
    expectEqual(
      refs.filter((ref) => !isInModel(ref) || ruleTitle(ref.rule) === ""),
      [],
    );
  },
};

const NAMED_PROPERTIES = Object.entries(PROPERTIES);

/** Checks all properties on one step, because a test for each property runs the same operations once more. */
function holdsAll(step: Step): void {
  for (const [name, holds] of NAMED_PROPERTIES) {
    try {
      holds(step);
    } catch (cause) {
      throw new Error(`does not hold: ${name}`, { cause });
    }
  }
}

const EDGES_NOT_IN_MODEL = [
  // The insert of a new key can shrink a record with a delete mark, and its update merges as a delete does
  "delete: mark-secondary -> should-merge",
  // The model tries the siblings in two steps, and a merge into the left one leaves out the right one
  "delete: merge-left -> release-condition",
  // One operation can take pointers out of two branch nodes of a level, and each one starts the flow over
  "delete: merge-left -> should-merge",
  "delete: merge-right -> should-merge",
  "delete: shrink-root -> should-merge",
  // The model has the early split as a rule (early-split), whose rows lead to the pessimistic mode
  "insert: fits -> release",
  "insert: fits-after-reorganize -> release",
  // The second split of a leaf adds a second pointer to the level above, which starts the flow over
  "insert: is-root -> is-root",
  // The insert of a key with a delete mark goes on as an update, which splits as an insert does
  "insert: leaf-latch -> is-root",
  // The model has the second split as a rule (split-retry) and not as a step of the flow
  "insert: split -> split-position",
  // The leaf the position is restored to can be the first one, which has no leaf on the left to release
  "scan-backward: at-infimum -> reach-infimum",
  // Another operation can merge the leaf on the left away while the scan holds no latch
  "scan-backward: read-left -> latch-current",
];

/** The tree without what does not steer an operation: the names of the nodes, the pages and the values. */
function shapeOf(tree: Tree): string {
  const marks = recordsOf(tree)
    .flatMap(({ deleted }) => deleted ?? [])
    .sort((a, b) => a - b);
  return JSON.stringify(
    tree.nodes.map((node) => [
      node.level,
      node.lastInsert,
      node.records.map((record) => [
        record.key,
        sizeOf(record),
        record.deleted === undefined ? -1 : marks.indexOf(record.deleted),
      ]),
      // Where all records have one size, the places of removed ones do not steer an insert
      tree.nodes.some(({ records }) => records.some((record) => sizeOf(record) > 1)) ? [node.holes, node.lost] : [],
    ]),
  );
}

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

  it("searches again by the key when a record leaves the saved page during a backward scan", () => {
    // GIVEN
    const tree = treeAfter(emptyTree, [...inserts(...tens(13)), { kind: "delete", key: 120 }]);

    // WHEN
    const frames = run(tree, { kind: "scan", key: 130, isBackward: true, interrupt: { kind: "purge" } });

    // THEN
    expect(frames.some((frame) => passes(frame, "search-again"))).toBe(true);
    expect(frames.at(-1)?.output).toEqual([130, 110, 100, 90, 80, 70, 60, 50, 40, 30, 20, 10]);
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

  it.each([
    { count: 6, sizes: [1], trees: 33520 },
    { count: 3, sizes: [1, 2], trees: 3092 },
  ])(
    "holds every property on every tree that $count keys of the sizes $sizes can reach with one delete mark at a time",
    ({ count, sizes, trees }) => {
      // GIVEN
      const keys = Array.from({ length: count }, (_, at) => at + 1);
      const operations: Operation[] = [
        { kind: "purge" },
        ...keys.flatMap((key): Operation[] => [
          ...sizes.map((size): Operation => ({ kind: "insert", key, size })),
          // With one size, an update changes nothing that steers an operation
          ...(sizes.length > 1 ? sizes.map((size): Operation => ({ kind: "update", key, size })) : []),
          { kind: "delete", key },
          { kind: "search", key },
          { kind: "scan", key },
          { kind: "scan", key, isBackward: true },
          { kind: "scan", key, isBackward: true, interrupt: { kind: "purge" } },
          { kind: "scan", key, isBackward: true, interrupt: { kind: "purge" }, isLate: true },
          { kind: "estimate", key: 1, to: key },
          { kind: "estimate", key, to: count },
        ]),
      ];
      const reached = new Map([[shapeOf(emptyTree), emptyTree]]);

      // WHEN
      for (const tree of reached.values()) {
        for (const operation of operations) {
          const step = stepOf(tree, operation);

          // THEN
          for (const holds of Object.values(PROPERTIES)) holds(step);
          const marked = recordsOf(step.after).filter((record) => record.deleted !== undefined);
          const shape = shapeOf(step.after);
          // Trees with more marks are 10 times as many, and the series of operations cover them
          if (marked.length <= 1 && !reached.has(shape)) reached.set(shape, step.after);
        }
      }
      expect(reached.size).toBe(trees);
    },
    300_000,
  );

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
