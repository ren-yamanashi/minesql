import type { Answer } from "../answer";
import { Nodes } from "../nodes/nodes";
import { type Mode, stopAt } from "./stop-at";

const keys = [10, 20, 30];

function Stops({ mode }: { mode: Mode }) {
  return [20, 25].map((key) => {
    const at = stopAt(mode, keys, key);
    const cells = ["下端:1.4", ...keys, "上端:1.4"].map((cell, index) => (index === at + 1 ? `+${cell}` : cell));
    return <Nodes key={key} nodes={[{ cells: cells.join(" "), label: `${key} を探す` }]} />;
  });
}

export const searchMode: Answer = {
  ask: "キーより大きい方と小さい方のどちらを探し、等しいキーを含めるか",
  cases: [
    {
      id: "ge",
      when: "GE (以上)",
      then: "キー以上で一番小さい",
      figure: <Stops mode="GE" />,
      effect: "無ければ、上端レコードに止まる",
      details: [
        { rule: "search-mode", part: "rows.GE" },
        { rule: "branch-search-mode", part: "rows.GE" },
      ],
    },
    {
      id: "g",
      when: "G (より大きい)",
      then: "キーより大きくて一番小さい",
      figure: <Stops mode="G" />,
      effect: "無ければ、上端レコードに止まる",
      details: [
        { rule: "search-mode", part: "rows.G" },
        { rule: "branch-search-mode", part: "rows.G" },
      ],
    },
    {
      id: "le",
      when: "LE (以下)",
      then: "キー以下で一番大きい",
      figure: <Stops mode="LE" />,
      effect: "無ければ、下端レコードに止まる",
      details: [{ rule: "search-mode", part: "rows.LE" }, { rule: "insert-position" }, { rule: "insert-hint" }],
      next: "same-key",
    },
    {
      id: "l",
      when: "L (より小さい)",
      then: "キーより小さくて一番大きい",
      figure: <Stops mode="L" />,
      effect: "無ければ、下端レコードに止まる",
      details: [{ rule: "search-mode", part: "rows.L" }],
    },
  ],
  common: ["search-from-root", "root-page-fixed", "in-node-search", "binary-search-carry"],
};
