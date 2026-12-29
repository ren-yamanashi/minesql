import type { Answer } from "../answer";
import { LatchedTree } from "./latched-tree";

export const latchOrder: Answer = {
  ask: "その操作は、どこまで変えるか",
  cases: [
    {
      id: "read",
      when: "何も変えない (検索と走査)",
      then: "上から下へ S で取る",
      figure: <LatchedTree tree="S" root="S" branch="S" leaves={[undefined, "S", undefined]} />,
      effect: "リーフノードのページラッチを取ったら、ツリーラッチと上のノードのページラッチを解放する",
      details: [{ rule: "latch-by-operation", part: "rows.検索と走査" }],
    },
    {
      id: "leaf",
      when: "リーフノードだけ (楽観モード)",
      then: "リーフノードだけを X で取る",
      figure: <LatchedTree tree="S" root="S" branch="S" leaves={[undefined, "X", undefined]} />,
      effect: "リーフノードのページラッチを取ったら、ツリーラッチと上のノードのページラッチを解放する",
      details: [{ rule: "latch-by-operation", part: "rows.リーフノードだけの挿入・削除 (楽観モード)" }],
    },
    {
      id: "structure",
      when: "分割やマージもする (悲観モード)",
      then: "変わりうるノードを X で取る",
      figure: <LatchedTree tree="SX" root="SX" branch="X" leaves={["X", "X", "X"]} />,
      effect:
        "ツリーラッチは、残りの変更がリーフノードの中だけで済むと分かれば、途中で解放する。ページラッチは、操作の終わりまで持つ",
      details: [
        { rule: "latch-by-operation", part: "rows.分割やマージを伴う挿入・削除 (悲観モード)" },
        { rule: "tree-latch-release" },
        { rule: "tree-latch-keep" },
        { rule: "page-latch-kept" },
        { rule: "pessimistic-branch-latch" },
        { rule: "return-to-parent" },
      ],
      simulation: "85 を挿入してルートノードまで分割",
    },
  ],
  common: ["latch-order", "latch-order-same-level", "sx-compatibility", "no-tree-x-latch"],
};
