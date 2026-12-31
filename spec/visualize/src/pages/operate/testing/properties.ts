import { isDeepStrictEqual } from "node:util";
import { expect } from "vite-plus/test";
import { ruleTitle } from "../rule-title";
import { levelOf, rank } from "../simulate/edit";
import { type Operation, run, treeAfter } from "../simulate/run";
import { type Frame, TREE } from "../simulate/trace";
import { findNode, type Key, sizeOf, type Tree, type TreeNode, type TreeRecord } from "../tree";
import { isInModel, missingEdges } from "./model-checks";

export const leavesOf = (tree: Tree): Key[][] =>
  levelOf(tree, 0).map((node) => node.records.map((record) => record.key));

export const heightOf = (tree: Tree): number => findNode(tree, tree.root).level + 1;

const cellsOf = (records: readonly TreeRecord[]): number =>
  records.reduce((cells, record) => cells + sizeOf(record), 0);

const keysOf = (records: readonly TreeRecord[]): Key[] => records.map(({ key }) => key);

/** Whether the first place of a removed record, or the area no record has used, takes the cells. */
function takesAsIs({ capacity }: Tree, { records, holes, lost }: TreeNode, size: number): boolean {
  const unused = capacity - cellsOf(records) - lost - holes.reduce((cells, hole) => cells + hole, 0);
  return unused >= size || (holes.length > 0 && holes[0] >= size);
}

/** What breaks the shape of a B+Tree, or nothing. */
export function problemsOf(tree: Tree): string[] {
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

export const recordsOf = (tree: Tree): TreeRecord[] => levelOf(tree, 0).flatMap((node) => node.records);

type Content = { value?: number; size: number };

/** The keys with the values and the sizes a reader finds in the tree. */
const contentOf = (tree: Tree): [Key, Content][] =>
  recordsOf(tree).flatMap((record): [Key, Content][] =>
    record.deleted === undefined ? [[record.key, { value: record.value, size: sizeOf(record) }]] : [],
  );

type Mark = { key: Key; order: number; isTakenOff: boolean };

/** The delete marks that a purge still comes for, from the one put first. An insert has taken some off their records. */
export const marksOf = (tree: Tree): Mark[] =>
  recordsOf(tree)
    .flatMap(({ key, deleted, unmarked = [] }): Mark[] => [
      ...unmarked.map((order) => ({ key, order, isTakenOff: true })),
      ...(deleted === undefined ? [] : [{ key, order: deleted, isTakenOff: false }]),
    ])
    .sort((a, b) => a.order - b.order);

/** The record that a purge or a rollback takes out of the tree: the one whose delete mark was put first and is still
 * on it, or the one an insert wrote, which has no delete mark and none that an insert took off. */
function takenOutOf(tree: Tree, operation: Operation): TreeRecord | undefined {
  const records = recordsOf(tree);
  if (operation.kind === "rollback")
    return records.find(
      ({ key, deleted, unmarked = [] }) => key === operation.key && deleted === undefined && unmarked.length === 0,
    );
  const [first] = marksOf(tree);
  if (operation.kind !== "purge" || first === undefined || first.isTakenOff) return undefined;
  return records.find(({ key }) => key === first.key);
}

/** The tree as text without the delete marks that inserts took off. */
const withoutTakenOff = (tree: Tree): string =>
  JSON.stringify(tree, (name, value: unknown) => (name === "unmarked" ? undefined : value));

export const passes = (frame: Frame, step: string): boolean => frame.path.some((visit) => visit.step === step);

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

export function stepOf(before: Tree, operation: Operation): Step {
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

/** The keys of the leaves after the record leaves its leaf, as the specification puts them. */
function removalBySpecification(tree: Tree, first: TreeRecord): Key[][] {
  const leaves = levelOf(tree, 0).map(({ records }) => records);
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
export const PROPERTIES: Record<string, (step: Step) => void> = {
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
    if (operation.kind === "rollback" && takenOutOf(before, operation) !== undefined) map.delete(operation.key);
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
      (operation.kind === "rollback" && takenOutOf(before, operation) === undefined) ||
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
    if (operation.kind === "purge" || operation.kind === "rollback" || operation.kind === "rekey") return;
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
    const passing = frames.filter((frame) => passes(frame, "descend-unlatched"));
    if (passing.length === 0) return;
    // A purge can start over from the root
    const way = passing.slice(passing.findLastIndex(({ tree, focus }) => focus?.nodes?.[0] === tree.root));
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

  "takes out the record whose delete mark was put first for a purge, and the record of an insert for its rollback, and merges leaves only when the specification says":
    ({ before, operation, after }) => {
      if (operation.kind !== "purge" && operation.kind !== "rollback") return;
      const gone = takenOutOf(before, operation);
      expect(leavesOf(after)).toEqual(gone === undefined ? leavesOf(before) : removalBySpecification(before, gone));
    },

  "keeps each delete mark until a purge comes for it, on the record or taken off by an insert, and a purge forgets the one put first and nothing else of a record that an insert used again":
    ({ before, operation, frames, after }) => {
      // The update of a key puts a mark and inserts, which other operations do one at a time
      if (operation.kind === "rekey" || interruptOf({ operation, frames }) !== undefined) return;
      const marks = marksOf(before);
      const isAlive = "key" in operation && contentOf(before).some(([key]) => key === operation.key);
      let expected = marks;
      if (operation.kind === "purge") expected = marks.slice(1);
      if (operation.kind === "delete" && isAlive)
        expected = [...marks, { key: operation.key, order: (marks.at(-1)?.order ?? 0) + 1, isTakenOff: false }];
      if (operation.kind === "insert")
        expected = marks.map((mark) => (mark.key === operation.key ? { ...mark, isTakenOff: true } : mark));
      expectEqual(marksOf(after), expected);
      if (operation.kind === "purge" && marks[0]?.isTakenOff)
        expectEqual(withoutTakenOff(after), withoutTakenOff(before));
    },

  "takes the record of an insert out for its rollback by the steps of a purge, without the choice and the judgment of the purge":
    ({ before, operation, frames, after }) => {
      const gone = operation.kind === "rollback" ? takenOutOf(before, operation) : undefined;
      expectEqual(
        frames.flatMap(({ rules = [] }, at) => (rules.some(({ rule }) => rule === "rollback-delete") ? [at] : [])),
        gone === undefined ? [] : [0],
      );
      if (gone === undefined) return;
      expectEqual(frames[0].rules, [{ rule: "rollback-delete" }]);
      expectEqual(frames[0].focus?.records?.keys, [gone.key]);
      // A purge comes for the same record first when its delete mark is older than any other
      const marked = {
        ...before,
        nodes: before.nodes.map((node) => ({
          ...node,
          records: node.records.map((record) => (record === gone ? { ...record, deleted: 0 } : record)),
        })),
      };
      const byPurge = run(marked, { kind: "purge" }).filter(
        (frame) => !passes(frame, "purge-select") && !frame.rules?.some(({ rule }) => rule === "purge-unchanged-only"),
      );
      const shown = ({ path, text, note, rules, latches, level, changeMode, focus }: Frame) => ({
        path,
        text,
        note,
        rules,
        latches,
        level,
        changeMode,
        focus,
      });
      expectEqual(frames.slice(1, -1).map(shown), byPurge.slice(0, -1).map(shown));
      expectEqual(after, byPurge.at(-1)?.tree);
    },

  "judges under the X latch of the leaf whether a purge removes the record, once, by whether an insert took the delete mark off, and names the judgment as a second one after a change of the mode":
    ({ before, operation, frames }) => {
      const judges = frames.flatMap((frame, at) =>
        frame.rules?.some(({ rule }) => rule === "purge-unchanged-only") ? [at] : [],
      );
      const [first] = marksOf(before);
      expectEqual(judges.length, operation.kind === "purge" && first !== undefined ? 1 : 0);
      expectEqual(
        frames.some(({ rules = [] }) => rules.some(({ rule }) => rule === "purge-recheck-after-switch")),
        judges.length === 1 && frames.some(({ changeMode }) => changeMode === "pessimistic"),
      );
      if (judges.length === 0) return;
      const [at] = judges;
      const { tree, latches, focus, rules = [] } = frames[at];
      const [leaf] = focus?.nodes ?? [];
      const keysIn = (one: Tree) => keysOf(findNode(one, leaf).records);
      expectEqual(rules.at(-1), { rule: "purge-unchanged-only", part: first.isTakenOff ? "otherwise" : "cases.1" });
      expectEqual(focus?.records?.keys, [first.key]);
      expectEqual(
        latches.filter(({ on }) => on === leaf),
        [{ on: leaf, mode: "X" }],
      );
      expectEqual(
        frames[at - 1].latches.filter(({ on }) => on === leaf),
        [{ on: leaf, mode: "X" }],
      );
      expectEqual(
        [keysIn(tree).includes(first.key), keysIn(frames[at + 1].tree).includes(first.key)],
        [true, first.isTakenOff],
      );
    },

  "names an underflow, and whether a sibling takes the records, by the cells of the nodes": ({ before, frames }) => {
    const names = ({ rules = [] }: Frame, name: string) => rules.some(({ rule }) => rule === name);
    frames.forEach((frame, at) => {
      const old = at === 0 ? before : frames[at - 1].tree;
      const nodes = levelOf(old, frame.level);
      const cellsIn = (id: string | undefined) => cellsOf(nodes.find((node) => node.id === id)?.records ?? []);
      const gone = nodes.find(({ id }) => !frame.tree.nodes.some((node) => node.id === id))?.id;
      const [first, second] = frame.focus?.nodes ?? [];
      const isKept = frame.path.some(({ step, answer }) => step === "should-merge" && answer === "no");
      const isJudged = passes(frame, "merge-left") || (isKept && first !== old.root);
      expectEqual([names(frame, "underflow"), names(frame, "merge-threshold")], [isJudged, isJudged]);
      if (isJudged) {
        const judged = gone ?? (isKept ? first : (second ?? first));
        expectEqual(cellsIn(judged) < old.capacity / 2, !isKept);
      }
      const merges = names(frame, "merge-left") || names(frame, "merge-right");
      expectEqual(names(frame, "can-merge"), merges || names(frame, "merge-needs-fit"));
      if (names(frame, "merge-needs-fit")) expectEqual(cellsIn(first) + cellsIn(second) > old.capacity, true);
      if (merges) expectEqual(cellsIn(first) + cellsIn(gone) <= old.capacity, true);
      expectEqual(names(frame, "no-redistribute"), passes(frame, "merge-right") && gone === undefined);
      if (names(frame, "no-redistribute")) {
        const here = nodes.findIndex(({ id }) => id === first);
        const beside = [nodes[here - 1], nodes[here + 1]].filter((node) => node !== undefined);
        expectEqual(frame.tree.nodes.some(({ id }) => id === first) && cellsIn(first) < old.capacity / 2, true);
        expectEqual(
          beside.filter(({ id }) => cellsIn(id) + cellsIn(first) <= old.capacity),
          [],
        );
      }
    });
  },

  "names the middle as the position of a split exactly when the split goes neither right nor left": ({ frames }) => {
    for (const { path, rules = [] } of frames) {
      if (!path.some(({ step }) => step === "split-position")) continue;
      const isNeither = rules.some(({ rule, part }) => rule === "split-direction" && part === "otherwise");
      expectEqual(
        rules.some(({ rule }) => rule === "split-middle"),
        isNeither,
      );
    }
  },

  "names the place that a new record takes in a leaf as the specification says": ({ operation, frames }) => {
    if (operation.kind !== "insert") return;
    const { size = 1 } = operation;
    for (const { tree, path, focus, rules = [] } of frames) {
      const fits = path.some(
        ({ flow, step, answer }) =>
          flow === "insert" && ["fits", "fits-after-reorganize"].includes(step) && answer === "yes",
      );
      if (!fits || rules.some(({ rule }) => rule === "early-split")) continue;
      const named = rules.find(({ rule }) => rule === "insert-space");
      const leaf = findNode(tree, focus?.nodes?.[0] ?? "");
      const fitsFreed = leaf.holes.length > 0 && leaf.holes[0] >= size;
      expectEqual(named?.part, fitsFreed ? "cases.1" : takesAsIs(tree, leaf, size) ? "cases.2" : "otherwise");
    }
  },

  "names the row by which an insert leaves the optimistic mode or stays in it, as the specification says": ({
    operation,
    frames,
  }) => {
    if (operation.kind !== "insert") return;
    const { size = 1 } = operation;
    for (const { tree, path, focus, rules = [] } of frames) {
      const asked = path.filter(({ flow, step }) => flow === "insert" && step.startsWith("fits"));
      if (asked.length === 0) continue;
      const named = rules.find(({ rule }) => rule === "insert-switch-to-pessimistic");
      if (rules.some(({ rule }) => rule === "early-split")) {
        expectEqual(named, undefined);
        continue;
      }
      const leaf = findNode(tree, focus?.nodes?.[0] ?? "");
      const packed = tree.capacity - cellsOf(leaf.records);
      const unused = packed - leaf.holes.reduce((cells, hole) => cells + hole, 0) - leaf.lost;
      const switches = unused === packed ? packed < size : packed < size && leaf.records.length >= 2 && unused < size;
      const row = !switches ? "rows.4" : unused === packed ? "rows.1" : "rows.2";
      expectEqual(named?.part, row);
      expectEqual(
        asked.every(({ answer }) => answer === "no"),
        row !== "rows.4",
      );
    }
  },

  "names how an operation takes its latches by what it holds once it lets go of the tree, and never takes the tree in X":
    ({ frames }) => {
      frames.forEach(({ latches, rules = [] }, at) => {
        const onTree = latches.find(({ on }) => on === TREE);
        expect(onTree?.mode).not.toBe("X");
        const named = rules.filter(({ rule }) =>
          ["latch-by-operation", "sx-compatibility", "no-tree-x-latch"].includes(rule),
        );
        if (onTree === undefined || frames[at - 1]?.latches.includes(onTree)) {
          expectEqual(named, []);
          return;
        }
        if (onTree.mode === "SX") {
          expectEqual(named, [
            { rule: "latch-by-operation", part: "rows.分割やマージを伴う挿入・削除 (悲観モード)" },
            { rule: "sx-compatibility", part: "rows.SX" },
            { rule: "no-tree-x-latch" },
          ]);
          return;
        }
        const alone = frames.slice(at).find((frame) => !frame.latches.some(({ on }) => on === TREE));
        const writes = alone?.latches.some(({ mode }) => mode === "X") === true;
        expectEqual(named, [
          {
            rule: "latch-by-operation",
            part: writes ? "rows.リーフノードだけの挿入・削除 (楽観モード)" : "rows.検索と走査",
          },
          { rule: "sx-compatibility", part: "rows.S" },
        ]);
      });
    },

  "names the order of the latches only where it takes a page latch below one it has, or beside one from left to right":
    ({ frames }) => {
      frames.forEach(({ tree, latches, rules = [] }, at) => {
        const held = frames[at - 1]?.latches ?? [];
        const pages = latches.filter(({ on }) => on !== TREE).map(({ on }) => findNode(tree, on));
        const taken = latches.filter((latch) => latch.on !== TREE && !held.includes(latch));
        const places = taken.map(({ on }) => findNode(tree, on));
        if (rules.some(({ rule }) => rule === "latch-order")) {
          expectEqual(
            places.some(({ level }) => pages.some((page) => page.level > level)),
            true,
          );
        }
        if (rules.some(({ rule }) => rule === "latch-order-same-level")) {
          const besides = places.flatMap((node) => {
            const row = levelOf(tree, node.level).map(({ id }) => id);
            const others = pages.filter((page) => page.level === node.level && page.id !== node.id);
            // The latches are in the order in which the operation took them
            const earlier = others.filter((page) => pages.indexOf(page) < pages.indexOf(node));
            return others.length === 0 ? [] : [earlier.every((page) => row.indexOf(page.id) < row.indexOf(node.id))];
          });
          expectEqual(besides.length > 0 && besides.every(Boolean), true);
        }
      });
    },

  "names where a search starts on each step that starts at the root": ({ frames }) => {
    for (const { tree, path, focus, rules = [] } of frames) {
      const starts = path.some(({ flow, step }) => flow === "search" && step === "start");
      expectEqual(
        rules.some(({ rule }) => rule === "search-from-root"),
        starts,
      );
      if (starts) expectEqual(focus?.nodes?.[0], tree.root);
    }
  },

  "names that an update neither splits nor merges exactly where it rewrites in place or stays in the optimistic mode, and keeps each record in its node until it has written":
    ({ frames }) => {
      const placesOf = ({ nodes }: Tree) => nodes.map(({ id, records }) => [id, keysOf(records)]);
      frames.forEach(({ tree, path, rules = [] }, at) => {
        const stays = path.some(
          ({ flow, step, answer }) =>
            flow === "update" &&
            ((step === "same-size" && answer === "yes") || (step === "must-switch" && answer === "no")),
        );
        expectEqual(
          rules.some(({ rule }) => rule === "update-keeps-structure"),
          stays,
        );
        if (!stays) return;
        const written = frames
          .slice(at)
          .find((frame) => passes(frame, "in-place") || passes(frame, "optimistic-update"));
        expectEqual(written === undefined ? undefined : placesOf(written.tree), placesOf(tree));
      });
    },

  "names that the early split is judged before the tree grows exactly where an insert splits the root early, while the root is still a leaf":
    ({ frames }) => {
      frames.forEach(({ tree, focus, rules = [] }, at) => {
        const isEarlyAtRoot = rules.some(({ rule }) => rule === "early-split") && focus?.nodes?.[0] === tree.root;
        expectEqual(
          rules.some(({ rule }) => rule === "early-split-before-raise"),
          isEarlyAtRoot,
        );
        if (!isEarlyAtRoot) return;
        expectEqual(findNode(tree, tree.root).level, 0);
        expectEqual(
          frames.slice(at).some((frame) => passes(frame, "raise")),
          true,
        );
      });
    },

  "names the upper limit of an estimate as the specification says": ({ before, operation, frames }) => {
    if (operation.kind !== "estimate") return;
    const named = frames.flatMap(({ rules = [] }) => rules.filter(({ rule }) => rule === "estimate-upper-limit"));
    const isHalfZero = Math.floor(contentOf(before).length / 2) === 0;
    for (const { part } of named) expectEqual(part, isHalfZero ? "cases.1" : "otherwise");
  },

  "counts each level of a range by the ends in it, and reads the pages between them only below a level with some": ({
    operation,
    frames,
  }) => {
    if (operation.kind !== "estimate") return;
    let isApart = false;
    for (const { tree, rules = [], focus } of frames) {
      const named = rules.find(({ rule }) => rule === "count-between");
      if (named === undefined) continue;
      const [lower, upper] = focus?.bounds ?? [];
      const isAtEnds = lower.index + 1 >= findNode(tree, lower.node).records.length && upper.index === 0;
      let part = isAtEnds ? "cases.3" : "cases.4";
      if (lower.node === upper.node) part = lower.index === upper.index ? "cases.1" : "cases.2";
      expectEqual(named.part, isApart ? "otherwise" : part);
      isApart ||= focus?.counted?.some(({ keys }) => keys.length > 0) ?? false;
    }
  },

  "shows on the way down the node it latches, and the pages of the nodes above that it still holds": ({ frames }) => {
    for (const { tree, latches, focus, note = "", ...frame } of frames) {
      if (!frame.path.some(({ flow, step }) => flow === "search" && step === "child-latch")) continue;
      const id = focus?.nodes?.[0];
      expectEqual([latches.at(-1)?.on, focus?.via], [id, [id]]);
      const above = latches.filter(({ on }) => on !== TREE && on !== id).map(({ on }) => findNode(tree, on));
      const pages = above.filter(({ level }) => level > 0).map(({ page }) => `ページ ${page}`);
      expectEqual(note.match(/ページ \d+(?=、| のラッチは)/g) ?? [], pages);
    }
  },

  "creates the new node of a split on the page next to the split one when that page is free, and names the page it asks for":
    ({ frames }) => {
      frames.forEach((frame, at) => {
        if (!passes(frame, "create-node")) return;
        const old = frames[at - 1].tree;
        const position = frames.slice(0, at).findLast((one) => passes(one, "split-position"));
        const split = findNode(old, position?.focus?.cut?.node ?? "");
        const added = frame.tree.nodes.find(({ id }) => !old.nodes.some((node) => node.id === id));
        const nodes = levelOf(frame.tree, frame.level).map(({ id }) => id);
        const isRight = nodes.indexOf(added?.id ?? "") > nodes.indexOf(split.id);
        const wanted = split.page + (isRight ? 1 : -1);
        const isFree = wanted > 0 && old.nodes.every(({ page }) => page !== wanted);
        expectEqual(added?.page === wanted, isFree);
        expectEqual(frame.rules, [{ rule: "new-node-page", part: isRight ? "rows.右" : "rows.左" }]);
        expectEqual(frame.note?.includes(`${wanted}${isFree ? "。新しい" : "。このページは確保できない"}`), true);
      });
    },

  "puts the cursor of a backward scan that searches again on the last record smaller than the saved key": ({
    operation,
    frames,
  }) => {
    if (!isBackward(operation)) return;
    frames.forEach((frame, at) => {
      if (!passes(frame, "search-again")) return;
      const before = frames.slice(0, at + 1).findLast(({ saved }) => saved !== undefined)?.saved?.before;
      const placing = frames.slice(at).find((one) => passes(one, "place"));
      if (before === undefined || placing === undefined) throw new Error("no saved key, or no second search by it");
      const { tree, focus, rules = [] } = placing;
      const lastBefore = ({ records }: TreeNode) => records.findLast(({ key }) => rank(key) < before);
      let leaf = findNode(tree, tree.root);
      while (leaf.level > 0) leaf = findNode(tree, lastBefore(leaf)?.child ?? "");
      const expected = lastBefore(leaf);
      expectEqual(focus?.nodes, [leaf.id]);
      expectEqual(focus?.records?.keys, expected === undefined ? undefined : [expected.key]);
      expectEqual(
        rules.some(({ rule, part }) => rule === "search-mode" && part === "rows.L"),
        true,
      );
    });
  },

  "takes the X latches of the branch nodes that the specification says, and changes none above them": ({
    operation,
    frames,
  }) => {
    const isRule = ({ rules = [] }: Frame, name: string) => rules.some(({ rule }) => rule === name);
    const latchings = frames.flatMap((frame, at) =>
      frame.path.length === 0 && isRule(frame, "pessimistic-branch-latch") ? [at] : [],
    );
    const hasTreeLatch = (frame?: Frame) =>
      frame?.latches.some(({ on, mode }) => on === TREE && mode === "SX") ?? false;
    const starts = frames.filter(
      (frame, at) =>
        hasTreeLatch(frame) && !hasTreeLatch(frames[at - 1]) && findNode(frame.tree, frame.tree.root).level > 0,
    );
    expectEqual(latchings.length, starts.length);
    latchings.forEach((at, nth) => {
      const { tree, latches } = frames[at];
      const start = nth === 0 ? 0 : latchings[nth - 1] + 1;
      const descent = frames.slice(start, at).filter((frame) => passes(frame, "descend-unlatched"));
      const last = descent.slice(descent.findLastIndex(({ focus }) => focus?.nodes?.[0] === tree.root));
      const way = last.map(({ focus }) => ({
        node: findNode(tree, focus?.nodes?.[0] ?? ""),
        child: focus?.via?.[0],
      }));
      const siblingsOf = ({ id, level }: TreeNode) => {
        const nodes = levelOf(tree, level);
        const place = nodes.findIndex((node) => node.id === id);
        return { hasLeft: place > 0, hasRight: place < nodes.length - 1 };
      };

      // A purge starts over at the first pointer at an end of its node with a sibling there
      const ends = way.flatMap(({ node, child }) => {
        const { hasLeft, hasRight } = siblingsOf(node);
        if (hasLeft && node.records[0].child === child) return [{ on: node.id, part: "rows.1" }];
        return hasRight && node.records.at(-1)?.child === child ? [{ on: node.id, part: "rows.2" }] : [];
      });
      const turns = frames
        .slice(start, at)
        .filter((frame) => isRule(frame, "delete-only-descend-again"))
        .map(({ focus, rules }) => ({ on: focus?.nodes?.[0], part: rules?.[0].part }));
      const isRemoval = operation.kind === "purge" || operation.kind === "rollback";
      expectEqual(turns, isRemoval ? ends.slice(0, 1) : []);

      const isUnreached = ({ node, child }: (typeof way)[number]): boolean => {
        const { hasLeft, hasRight } = siblingsOf(node);
        const cells = cellsOf(node.records);
        const losesOne = cells - 1 >= tree.capacity / 2 && (hasLeft || hasRight);
        if (isRemoval && turns.length === 0) return losesOne;
        const count = 2 ** (node.level - 1);
        const place = node.records.findIndex((record) => record.child === child);
        return (
          node.records.length > count * 2 &&
          place > 0 &&
          (!hasLeft || place + 1 > count) &&
          (!hasRight || node.records.length - place > count) &&
          cells - count >= tree.capacity / 2 &&
          (hasLeft || hasRight) &&
          tree.capacity - cells >= 2
        );
      };
      const from = Math.max(0, way.findLastIndex(isUnreached));
      const root = from > 0 ? [{ on: tree.root, mode: "SX" }] : [];
      expectEqual(
        latches.filter(({ on }) => on !== TREE),
        [...root, ...way.slice(from).map(({ node }) => ({ on: node.id, mode: "X" }))],
      );
      const above = way.slice(0, from).map(({ node }) => node.id);
      const released = frames.findIndex((frame, one) => one > at && frame.latches.length === 0);
      const later = frames.slice(at, released).flatMap((frame) => frame.latches);
      expectEqual(
        later.filter(({ on, mode }) => mode === "X" && above.includes(on)),
        [],
      );
    });
  },

  "names why the modify count of the saved page has changed": ({ before, operation, frames }) => {
    const interrupted = interruptOf({ operation, frames });
    for (const { tree, saved, rules = [] } of frames) {
      if (saved === undefined || !rules.some(({ rule }) => rule === "scan-backward-count-changed")) continue;
      if (interrupted === undefined) throw new Error("no operation that changes the page");
      // The changes of the page in the frames of the other operation, which tell a removal from a reorganization
      const others = run(before, interrupted);
      const trees = [before, ...others.map((frame) => frame.tree)];
      const pageIn = (one: Tree) => one.nodes.find(({ id, level }) => id === saved.node && level === 0);
      const hasRemoved = trees.some((one, at) => {
        const [now, old] = [pageIn(one), pageIn(trees[at - 1] ?? one)];
        return (
          old !== undefined &&
          now !== undefined &&
          keysOf(old.records).some((key) => !keysOf(now.records).includes(key))
        );
      });
      const node = pageIn(tree);
      let reason = hasRemoved ? "rows.レコードを消す" : "rows.ページを作り直す (再編成を含む)";
      const fromLeft = "rows.右の兄弟ノードへのマージと、右の兄弟ノードの先頭への挿入 (右の兄弟ノードのページ)";
      const takesFromLeft = others.some(({ rules: named = [] }, at) => {
        const [now, old] = [pageIn(trees[at + 1]), pageIn(trees[at])];
        return named.some(({ part }) => part === fromLeft) && (now?.records.length ?? 0) > (old?.records.length ?? 0);
      });
      if (takesFromLeft) reason = fromLeft;
      if (node === undefined) reason = "rows.ページを解放する";
      expectEqual(
        rules.filter(({ rule }) => rule === "page-modify-count").map(({ part }) => part),
        [reason],
      );
    }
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
export function holdsAll(step: Step): void {
  for (const [name, holds] of NAMED_PROPERTIES) {
    try {
      holds(step);
    } catch (cause) {
      throw new Error(`does not hold: ${name}`, { cause });
    }
  }
}

export const EDGES_NOT_IN_MODEL = [
  // The insert of a new key can shrink a record with a delete mark, and its update merges as a delete does
  "delete: mark-secondary -> should-merge",
  // The model tries the siblings in two steps, and a merge into the left one leaves out the right one
  "delete: merge-left -> release-condition",
  // One operation can take pointers out of two branch nodes of a level, and each one starts the flow over
  "delete: merge-left -> should-merge",
  "delete: merge-right -> should-merge",
  // The model has the judgment of a purge as a rule (purge-unchanged-only), and a purge that leaves the record ends at
  // the leaf without asking whether the leaf alone is enough
  "delete: purge-select -> leaf-latch",
  // One operation can take pointers out of two branch nodes of a level, and each one starts the flow over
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
  // The model has the second way down of a purge as a rule (delete-only-descend-again) and not as a step of the flow
  "search: descend-unlatched -> start",
];

/** The tree without what does not steer an operation: the names of the nodes, the pages and the values. `hasOneSize`
 * tells that no operation of the test writes a record of another size. */
export function shapeOf(tree: Tree, hasOneSize: boolean): string {
  const marks = marksOf(tree).map(({ order }) => order);
  return JSON.stringify(
    tree.nodes.map((node) => [
      node.level,
      node.lastInsert,
      node.records.map((record) => [
        record.key,
        sizeOf(record),
        record.deleted === undefined ? -1 : marks.indexOf(record.deleted),
        (record.unmarked ?? []).map((order) => marks.indexOf(order)),
      ]),
      // Where all records have one size, the places of removed ones do not steer an insert. A tree whose records
      // happen to have one size keeps them, since a later record of another size fits by them
      hasOneSize ? [] : [node.holes, node.lost],
    ]),
  );
}
