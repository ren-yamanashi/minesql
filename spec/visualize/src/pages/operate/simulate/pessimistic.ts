import type { RuleRef } from "../model-text";
import { findNode, type Tree, type TreeNode } from "../tree";
import { neighbours } from "./edit";
import { isUnderflow } from "./merge";
import { usedIn } from "./space";
import { choiceOf, IN_LEAF, pageText, PLACE, releaseAll, SAME_LEVEL } from "./descend";
import { cursorOf, keyText, routeTo } from "./search";
import { type Focus, type Trace, TREE, type Visit, visits } from "./trace";

const changeMode = "pessimistic";

/** Whether a merge below takes no more than a pointer out of the branch node when an operation only removes a record. */
function takesRemoval(tree: Tree, id: string): boolean {
  const { left, right } = neighbours(tree, id);
  return (left !== undefined || right !== undefined) && !isUnderflow(usedIn(findNode(tree, id)) - 1);
}

/**
 * Takes the X latches of the branch nodes that a split or a merge below can reach.
 * For an insert or an update these are all of them, because no node of this size has both the room for the pointers of
 * two splits and enough records to lose one without a merge.
 */
function latchBranches(trace: Trace, branches: string[], onlyRemoves: boolean): void {
  if (branches.length === 0) return;
  const from = onlyRemoves
    ? Math.max(
        0,
        branches.findLastIndex((id) => takesRemoval(trace.tree, id)),
      )
    : 0;
  const reached = branches.slice(from);
  const pages = reached.map((id) => pageText(findNode(trace.tree, id))).join("、");
  // The root holds the headers of the segments, so its latch is never left out
  if (from > 0) trace.take(branches[0], "SX");
  for (const id of reached) trace.take(id, "X");
  trace.show({
    text: "通ったブランチノードのページラッチを、上から順に取る",
    note:
      from > 0
        ? `分割やマージが及びうる${pages} を X で取る。それより上のノードには取らないが、ルートノードだけは SX で取る`
        : `分割やマージが及びうる${pages} を X で取る`,
    rules: [
      { rule: "pessimistic-branch-latch" },
      { rule: onlyRemoves ? "branch-unreached-delete-only" : "branch-unreached-insert-update" },
      ...(branches.length > 1 ? [{ rule: "latch-order" }] : []),
    ],
    changeMode,
    focus: { nodes: branches },
  });
}

/** The steps of each flow for what the way down does. */
const STEPS: Record<"insert" | "delete" | "update", { release?: Visit[]; again?: Visit[]; leaf: Visit[] }> = {
  insert: {
    release: visits("insert", "release"),
    again: visits("insert", "pessimistic"),
    leaf: visits("insert", "sibling-latch"),
  },
  delete: { leaf: visits("delete", "pessimistic") },
  update: {
    release: visits("update", "commit"),
    again: visits("restore-position", "is-pessimistic:yes", "search-again"),
    leaf: visits("update", "pessimistic"),
  },
};

/** The end of the branch node at which its pointer to the child stands, when the node has a sibling on that side. */
function sharedEndOf(tree: Tree, id: string, child: string): { rule: RuleRef; text: string } | undefined {
  const { left, right } = neighbours(tree, id);
  const node = findNode(tree, id);
  const { records } = node;
  const page = pageText(node);
  const rule = "delete-only-descend-again";
  if (left !== undefined && records[0].child === child)
    return { rule: { rule, part: "rows.1" }, text: `${page} の先頭にあり、${page} には左の兄弟ノードがある` };
  if (right !== undefined && records.at(-1)?.child === child)
    return { rule: { rule, part: "rows.2" }, text: `${page} の末尾にあり、${page} には右の兄弟ノードがある` };
  return undefined;
}

/** Goes from the root to the leaf while it holds no page latch. Tells whether it has to start over from the root. */
function descendUnlatched(
  trace: Trace,
  route: string[],
  key: number,
  { again, onlyRemoves }: { again?: Visit[]; onlyRemoves: boolean },
): boolean {
  const [root] = route;
  trace.show({
    path: [...visits("search", "start"), ...(again ?? [])],
    text: again === undefined ? "ルートノードから降り始める" : undefined,
    note: "悲観モードでは、降りる間はブランチノードのページラッチを取らない",
    rules: [{ rule: "pessimistic-branch-latch" }, { rule: "search-from-root" }],
    changeMode,
    focus: { nodes: [root] },
  });
  for (const [at, id] of route.slice(0, -1).entries()) {
    const { note, rule, focus } = choiceOf(trace, { id, child: route[at + 1] }, key, "LE");
    const end = onlyRemoves ? sharedEndOf(trace.tree, id, route[at + 1]) : undefined;
    if (end !== undefined) {
      trace.show({
        text: "挿入と更新の判定で、ルートノードから降り直す",
        note: `${note}。このノードポインタは${end.text}。レコードを消すだけの操作でも、境界キーが変わって上のレベルにノードポインタを挿入することがあるので、挿入も起きるものとして、ページラッチを取るブランチノードを決め直す`,
        rules: [end.rule],
        changeMode,
        focus,
      });
      return true;
    }
    trace.show({
      path: visits("search", "is-leaf:no", "binary-search", "linear", "is-pessimistic:yes", "descend-unlatched"),
      text: `${pageText(findNode(trace.tree, id))} から降りる先の子ノードを選び、ページラッチを取らずに降りる`,
      note,
      rules: [rule],
      changeMode,
      focus,
    });
  }
  return false;
}

/** Puts the cursor in the leaf, whose latch the operation has by then. */
function place(trace: Trace, leaf: TreeNode, key: number): void {
  const found = leaf.records[cursorOf(leaf, key)];
  const where =
    found === undefined
      ? `${key} 以下のキーが無いので、下端レコードにカーソルを置く`
      : `${key} 以下のキーのうち、一番大きい ${keyText(found.key)} にカーソルを置く`;
  trace.show({
    path: [...visits("search", "is-leaf:yes", "keeps-structure:yes"), ...PLACE],
    text: `${pageText(leaf)} の中で、${key} の位置を探す`,
    note: `${IN_LEAF.LE}。${where}。悲観モードでは、ツリーラッチをまだ解放しない`,
    rules: [{ rule: "search-mode", part: "rows.LE" }],
    changeMode,
    focus: {
      nodes: [leaf.id],
      records: found === undefined ? undefined : { node: leaf.id, keys: [found.key] },
      position: found === undefined ? { node: leaf.id, index: 0, label: "カーソル" } : undefined,
    },
  });
}

/** Releases the latch of the tree before the end of the operation, which keeps its page latches. */
export function releaseTreeEarly(
  trace: Trace,
  flow: keyof typeof STEPS,
  { row, note, focus }: { row: string; note: string; focus?: Focus },
): void {
  trace.release(TREE);
  trace.show({
    path: visits(flow, "release-condition:yes", "release-tree-latch"),
    text: "ツリーラッチを、操作の途中で解放する",
    note: `${note}。待っているほかの分割やマージは、ここから始められる。ページラッチは、操作の終わりまで持つ`,
    rules: [{ rule: "tree-latch-release", part: `rows.${row}` }, { rule: "page-latch-kept" }],
    focus,
  });
}

/** Goes down to the leaf of the key in the pessimistic mode, and holds the latches that a split or a merge needs. */
export function descendPessimistic(trace: Trace, key: number, flow: keyof typeof STEPS): void {
  const steps = STEPS[flow];
  const route = routeTo(trace.tree, key);
  const leaf = findNode(trace.tree, route[route.length - 1]);
  releaseAll(trace, undefined, steps.release);
  trace.take(TREE, "SX");
  trace.show({
    path: [...visits("search", "changes-structure:yes", "tree-latch-sx"), ...visits(flow, "tree-latch")],
    note: "分割やマージは複数のノードを書き換えるので、ツリーラッチを SX で取る。解放するのは、残りの変更がリーフノードの中だけで済むと分かったときか、操作の終わり。SX どうしは同時に持てないので、分割やマージをする操作は 1 つずつ進む",
    rules: [
      { rule: "latch-by-operation", part: "rows.分割やマージを伴う挿入・削除 (悲観モード)" },
      { rule: "sx-compatibility", part: "rows.SX" },
      { rule: "no-tree-x-latch" },
    ],
    changeMode,
  });
  let onlyRemoves = flow === "delete";
  if (descendUnlatched(trace, route, key, { again: steps.again, onlyRemoves })) {
    onlyRemoves = false;
    descendUnlatched(trace, route, key, { onlyRemoves });
  }
  latchBranches(trace, route.slice(0, -1), onlyRemoves);

  const { left, right } = neighbours(trace.tree, leaf.id);
  const nodes = [left, leaf, right].filter((node) => node !== undefined);
  for (const { id } of nodes) trace.take(id, "X");
  trace.show({
    path: steps.leaf,
    note:
      nodes.length === 1
        ? `${pageText(leaf)} を取る。兄弟ノードは無い`
        : `左から順に、${nodes.map(pageText).join("、")} を取る`,
    rules: [...(route.length > 1 ? [{ rule: "latch-order" }] : []), ...(nodes.length > 1 ? [SAME_LEVEL] : [])],
    changeMode,
    focus: { nodes: nodes.map(({ id }) => id) },
  });
  place(trace, leaf, key);
}
