import type { RuleRef } from "../model-text";
import { findNode, type TreeNode } from "../tree";
import { neighbours } from "./edit";
import { type Focus, type Trace, TREE, type Visit, visits } from "./trace";

/** The latch an operation takes on the leaf, and the steps of its own flow that stand for taking it.
 * `takesLeft` also takes the latch of the leaf on its left, before the one of the leaf. */
export type LeafLatch = { mode: "S" | "X"; path?: Visit[]; takesLeft?: boolean };

export const pageText = (node: TreeNode): string => `ページ ${node.page}`;

/** The rule for a page latch that an operation takes while it has one of the same level. */
export const SAME_LEVEL: RuleRef = { rule: "latch-order-same-level" };

export const IN_LEAF = {
  LE: "検索のモード LE で探す",
  GE: "検索のモード GE で探す",
  L: "検索のモード L で探す",
  G: "検索のモード G で探す",
};

/** How a search in each mode chooses the child in a branch node. */
const IN_BRANCH: Record<keyof typeof IN_LEAF, { lead: string; bound: string; rule: RuleRef }> = {
  LE: { lead: IN_LEAF.LE, bound: "以下の", rule: { rule: "search-mode", part: "rows.LE" } },
  L: { lead: IN_LEAF.L, bound: "より小さい", rule: { rule: "search-mode", part: "rows.L" } },
  G: {
    lead: "検索のモードは G で、ブランチノードでは LE に替えて探す",
    bound: "以下の",
    rule: { rule: "branch-search-mode", part: "rows.G" },
  },
  GE: {
    lead: "検索のモードは GE で、ブランチノードでは L に替えて探す",
    bound: "より小さい",
    rule: { rule: "branch-search-mode", part: "rows.GE" },
  },
};

export function releaseAll(trace: Trace, focus?: Focus, path?: Visit[]): void {
  if (trace.latches.length === 0) return;
  trace.release(...trace.latches.map(({ on }) => on));
  trace.show({
    path,
    text: "持っているラッチをすべて解放する",
    note: "mini-transaction (ページのラッチと redo ログを 1 つにまとめる単位) をコミットするときに、まとめて解放する",
    focus,
  });
}

/** Takes the latch of a node on the way down, with the ones of the nodes above it still held. */
function latchNode(trace: Trace, id: string, leaf: LeafLatch, path: Visit[], above: string[] = []): void {
  const node = findNode(trace.tree, id);
  const isLeaf = node.level === 0;
  const mode = isLeaf ? leaf.mode : "S";
  const isWrite = mode === "X";
  const name = above.length === 0 ? "ルートノード" : isLeaf ? "リーフノード" : "子ノード";
  const pagesAbove = above.map((one) => pageText(findNode(trace.tree, one))).join("、");
  const held = above.length === 0 ? "" : `通ってきた${pagesAbove} のラッチは、まだ持っている。`;
  const { left } = neighbours(trace.tree, id);
  const tookLeft = isLeaf && leaf.takesLeft === true && left !== undefined;
  if (isLeaf && leaf.takesLeft && left !== undefined) {
    trace.take(left.id, mode);
    trace.show({
      text: `降りる先の左にある${pageText(left)} のページラッチを ${mode} で取る`,
      note: `降りる先の${pageText(node)} で下端レコードに着いたら、${pageText(left)} へ移る。ラッチは左から右の順に取るので、先に取っておく`,
      rules: [{ rule: "scan-backward-latch-left-first" }],
      focus: { nodes: [left.id] },
    });
  }
  trace.take(id, mode);
  trace.show({
    path: [...path, ...(isLeaf ? (leaf.path ?? []) : [])],
    text: `${name}のページラッチを ${mode} で取る${isWrite ? " (楽観モード)" : ""}`,
    note: isWrite
      ? `${held}${pageText(node)} を書き換えるので X で取る。持っている間、ほかの操作は${pageText(node)} を読むことも書き換えることもできない`
      : `${held}${pageText(node)} を読むだけなので S で取る。ほかの操作も、同時に${pageText(node)} を読める`,
    rules:
      above.length === 0
        ? [{ rule: "search-from-root" }]
        : [{ rule: "latch-order" }, ...(tookLeft ? [SAME_LEVEL] : [])],
    changeMode: isWrite ? "optimistic" : undefined,
    focus: { nodes: [id], via: above.length === 0 ? undefined : [id] },
  });
}

/** Shows which child of the branch node a search in the mode goes down to, and why. */
export function choiceOf(
  trace: Trace,
  { id, child }: { id: string; child: string },
  key: number,
  mode: keyof typeof IN_LEAF,
): { note: string; rule: RuleRef; focus: Focus } {
  const { lead, bound, rule } = IN_BRANCH[mode];
  const chosen = findNode(trace.tree, id).records.find((one) => one.child === child)?.key ?? "min";
  const name = chosen === "min" ? "「最小」" : `${chosen} `;
  return {
    note: `${lead}。${key} ${bound}キーのうち、一番大きいのは${chosen === "min" ? "" : " "}${name}なので、${name}が指す${pageText(findNode(trace.tree, child))} へ降りる${chosen === "min" ? " (「最小」はどのキーよりも小さいとする)" : ""}`,
    rule,
    focus: { nodes: [id], via: [child], records: { node: id, keys: [chosen] } },
  };
}

/** Releases the latches of the tree and of the branch nodes, which an operation on a single leaf does once it has the
 * latch of the leaf, before it searches in there. */
function releaseTree(trace: Trace, leaf: string): void {
  const pages = trace.latches.filter(({ on }) => on !== TREE).map(({ on }) => findNode(trace.tree, on));
  const branches = pages.filter(({ level }) => level > 0);
  trace.release(TREE, ...branches.map(({ id }) => id));
  trace.show({
    path: visits(
      "search",
      "is-leaf:yes",
      "keeps-structure:no",
      "release-tree-latch",
      "release-branch-latches",
      "hold-leaf-latch",
    ),
    text: `ツリーラッチ${branches.length === 0 ? "" : "と、通ったブランチノードのページラッチ"}を解放する`,
    note: "ここから先は、リーフノードのページラッチだけを持つ",
    focus: { nodes: [leaf] },
  });
}

/** The steps of a search that look for the place in the leaf. */
export const PLACE = visits("search", "search-in-leaf", "place");

/** Goes down the route to the leaf, and holds only the page latch of the leaf when it returns. */
export function descend(trace: Trace, route: string[], key: number, mode: keyof typeof IN_LEAF, leaf: LeafLatch): void {
  releaseAll(trace);
  trace.take(TREE, "S");
  trace.show({
    path: visits("search", "changes-structure:no", "tree-latch-s"),
    note: "ツリー全体に 1 つあるラッチ。S は S とも SX とも同時に持てるので、ほかの操作と並行して進められる",
    rules: [
      {
        rule: "latch-by-operation",
        part: leaf.mode === "X" ? "rows.リーフノードだけの挿入・削除 (楽観モード)" : "rows.検索と走査",
      },
      { rule: "sx-compatibility", part: "rows.S" },
    ],
  });
  latchNode(trace, route[0], leaf, visits("search", "start"));
  route.slice(0, -1).forEach((id, at) => {
    const node = findNode(trace.tree, id);
    const child = route[at + 1];
    const { note, rule, focus } = choiceOf(trace, { id, child }, key, mode);
    trace.show({
      path: visits("search", "is-leaf:no", "binary-search", "linear"),
      text: `${pageText(node)} から、降りる先の子ノードを選ぶ`,
      note,
      rules: [rule],
      focus,
    });
    const path = visits("search", "is-pessimistic:no", "child-latch", "descend");
    latchNode(trace, child, leaf, path, route.slice(0, at + 1));
  });
  releaseTree(trace, route[route.length - 1]);
}

/** Moves from a leaf to the next one, and takes the latch there before it releases the one at hand. */
export function moveToNext(trace: Trace, from: string, to: string, mode: "S" | "X", frame: { note: string }): void {
  const next = pageText(findNode(trace.tree, to));
  trace.take(to, mode);
  trace.show({
    path: visits("move-to-next-leaf", "latch-next"),
    text: `隣のリーフノードのページラッチを ${mode} で取る`,
    note: `前後のつながりを使って、隣の${next} へ移る。ルートノードから探し直すことはしない`,
    rules: [{ rule: "scan-forward" }, SAME_LEVEL],
    focus: { nodes: [from, to] },
  });
  trace.release(from);
  const [first] = findNode(trace.tree, to).records;
  trace.show({
    path: visits("move-to-next-leaf", "release-current"),
    text: `${pageText(findNode(trace.tree, from))} のページラッチを解放し、${next} へ移る`,
    note: frame.note,
    focus: { nodes: [to], records: { node: to, keys: [first.key] } },
  });
}
