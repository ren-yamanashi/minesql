import { findNode, type TreeNode } from "../tree";
import { neighbours } from "./edit";
import { pageText, releaseAll } from "./descend";
import { type Trace, TREE, type Visit, visits } from "./trace";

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
  update: { release: visits("update", "commit"), leaf: visits("update", "pessimistic") },
};

/**
 * Goes down the route again in the pessimistic mode, and holds the latches that a split or a merge needs.
 * `stopsAt` tells whether a branch node takes the change from below without a split or a merge of its own.
 */
export function descendPessimistic(
  trace: Trace,
  route: string[],
  flow: keyof typeof STEPS,
  stopsAt: (node: TreeNode) => boolean,
): void {
  const steps = STEPS[flow];
  const leaf = findNode(trace.tree, route[route.length - 1]);
  releaseAll(trace, undefined, steps.release);
  trace.take(TREE, "SX");
  trace.show({
    path: visits(flow, "tree-latch"),
    note: "分割やマージは複数のノードを書き換えるので、ツリー全体のラッチを SX で取り、操作の間持ち続ける。SX どうしは同時に持てないので、分割やマージをする操作は 1 つずつ進む",
    changeMode,
  });
  trace.show({
    path: steps.again,
    text: "ルートノードからリーフノードまで降りる",
    note: "悲観モードでは、降りる間はブランチノードのページラッチを取らない",
    changeMode,
    focus: { nodes: route, via: route.slice(1) },
  });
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
}
