import { findNode, type TreeNode } from "../tree";
import { neighbours } from "./edit";
import { choiceOf, IN_LEAF, pageText, PLACE, releaseAll } from "./descend";
import { cursorOf, keyText, routeTo } from "./search";
import { type Focus, type Trace, TREE, type Visit, visits } from "./trace";

const changeMode = "pessimistic";

/** Takes the X latches of the branch nodes that a split or a merge below can reach. */
function latchBranches(trace: Trace, branches: string[], stopsAt: (node: TreeNode) => boolean): void {
  if (branches.length === 0) return;
  const from = Math.max(
    0,
    branches.findLastIndex((id) => stopsAt(findNode(trace.tree, id))),
  );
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
    rules: [{ rule: "pessimistic-branch-latch" }],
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

/** Goes from the root to the leaf while it holds no page latch. */
function descendUnlatched(trace: Trace, route: string[], key: number, again?: Visit[]): void {
  const [root] = route;
  trace.show({
    path: [...visits("search", "start"), ...(again ?? [])],
    text: again === undefined ? "ルートノードから降り始める" : undefined,
    note: "悲観モードでは、降りる間はブランチノードのページラッチを取らない",
    rules: [{ rule: "pessimistic-branch-latch" }],
    changeMode,
    focus: { nodes: [root] },
  });
  route.slice(0, -1).forEach((id, at) => {
    const { note, rule, focus } = choiceOf(trace, { id, child: route[at + 1] }, key, "LE");
    trace.show({
      path: visits("search", "is-leaf:no", "binary-search", "linear", "is-pessimistic:yes", "descend-unlatched"),
      text: `${pageText(findNode(trace.tree, id))} から降りる先の子ノードを選び、ページラッチを取らずに降りる`,
      note,
      rules: [rule],
      changeMode,
      focus,
    });
  });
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
    note: `${IN_LEAF.LE}。${where}。悲観モードでは、B+Tree レベルのラッチをまだ解放しない`,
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
    text: "B+Tree レベルのラッチを、操作の途中で解放する",
    note: `${note}。待っているほかの分割やマージは、ここから始められる。ページラッチは、操作の終わりまで持つ`,
    rules: [{ rule: "tree-latch-release", part: `rows.${row}` }, { rule: "page-latch-kept" }],
    focus,
  });
}

/**
 * Goes down to the leaf of the key in the pessimistic mode, and holds the latches that a split or a merge needs.
 * `stopsAt` tells whether a branch node takes the change from below without a split or a merge of its own.
 */
export function descendPessimistic(
  trace: Trace,
  key: number,
  flow: keyof typeof STEPS,
  stopsAt: (node: TreeNode) => boolean,
): void {
  const steps = STEPS[flow];
  const route = routeTo(trace.tree, key);
  const leaf = findNode(trace.tree, route[route.length - 1]);
  releaseAll(trace, undefined, steps.release);
  trace.take(TREE, "SX");
  trace.show({
    path: [...visits("search", "changes-structure:yes", "tree-latch-sx"), ...visits(flow, "tree-latch")],
    note: "分割やマージは複数のノードを書き換えるので、ツリー全体のラッチを SX で取る。解放するのは、残りの変更がリーフノードの中だけで済むと分かったときか、操作の終わり。SX どうしは同時に持てないので、分割やマージをする操作は 1 つずつ進む",
    changeMode,
  });
  descendUnlatched(trace, route, key, steps.again);
  latchBranches(trace, route.slice(0, -1), stopsAt);

  const { left, right } = neighbours(trace.tree, leaf.id);
  const nodes = [left, leaf, right].filter((node) => node !== undefined);
  for (const { id } of nodes) trace.take(id, "X");
  trace.show({
    path: steps.leaf,
    note:
      nodes.length === 1
        ? `${pageText(leaf)} を取る。兄弟ノードは無い`
        : `左から順に、${nodes.map(pageText).join("、")} を取る`,
    changeMode,
    focus: { nodes: nodes.map(({ id }) => id) },
  });
  place(trace, leaf, key);
}
