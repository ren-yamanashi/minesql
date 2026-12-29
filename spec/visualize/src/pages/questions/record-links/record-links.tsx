import type { Answer } from "../answer";
import { Nodes } from "../nodes/nodes";
import { Chain } from "./chain";

export const recordLinks: Answer = {
  ask: "どこからレコードをたどるか",
  cases: [
    {
      id: "record",
      when: "前のレコードから",
      then: "次のレコードの起点までの差をたどる",
      figure: (
        <Chain
          records={[
            { name: "下端", origin: 99 },
            { name: "1", origin: 126 },
            { name: "2", origin: 151 },
            { name: "上端", origin: 112 },
          ]}
        />
      ),
      effect: "キーの順に並び、上端レコードで終わる",
      details: [{ rule: "next-offset" }, { rule: "next-offset-write" }, { rule: "next-offset-read" }],
    },
    {
      id: "slot",
      when: "ページディレクトリから",
      then: "スロットの所有者へ飛ぶ",
      figure: (
        <Nodes
          nodes={[
            { cells: "10 20 30 +40", label: "スロット 1" },
            { cells: "50 60 70 +80", label: "スロット 2" },
          ]}
        />
      ),
      effect: "スロットは、所有する最後のレコードだけを指す",
      details: [{ rule: "slot-owner" }, { rule: "slot-ends" }, { rule: "owned-count" }, { rule: "slot-offset" }],
      next: "slot-count",
    },
    {
      id: "free",
      when: "削除で空いたレコードのリストから",
      then: "削除で空いた領域をたどる",
      figure: <Nodes nodes={[{ cells: "10 _ 30 _ 50" }]} />,
      effect: "挿入は、リストの先頭の領域を使い直す",
      details: [
        { rule: "free-list-push" },
        { rule: "insert-space-from-free-list" },
        { rule: "heap-number-from-free-list" },
      ],
      simulation: "削除で空いた領域に 45 を挿入",
    },
  ],
  common: ["origin-is-pointed", "heap-number", "insert-space-from-heap", "heap-number-from-heap"],
};
