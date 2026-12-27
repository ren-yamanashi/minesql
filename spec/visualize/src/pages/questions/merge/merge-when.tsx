import type { Answer } from "../answer";
import { Arrow, Nodes } from "../nodes/nodes";
import { Usage } from "./usage";

export const mergeWhen: Answer = {
  ask: "レコードを消した後や小さくした後、ノードはどうなったか",
  cases: [
    {
      id: "below",
      when: "50% を下回った",
      then: "兄弟ノードへのマージを試みる",
      figure: <Usage percent={35} />,
      effect: "マージできれば、ノードが 1 つ減る",
      details: [{ rule: "underflow" }, { rule: "merge-threshold" }],
      simulation: "パージで左の兄弟ノードへマージ",
      next: "merge-where",
    },
    {
      id: "enough",
      when: "50% 以上ある",
      then: "マージしない",
      figure: <Usage percent={65} />,
      effect: "ツリーの形は変わらない",
      details: [{ rule: "no-redistribute" }],
    },
    {
      id: "alone",
      when: "そのレベルに 1 つしかない",
      then: "レコードを親ノードへ持ち上げる",
      figure: (
        <>
          <Nodes isStacked nodes={[{ cells: "最小:2", label: "親ノード" }, { cells: "+10 +20 _ _" }]} />
          <Arrow label="持ち上げると" />
          <Nodes nodes={[{ cells: "+10 +20 _ _" }]} />
        </>
      ),
      effect: "ツリーが 1 段低くなる",
      details: [{ rule: "try-merge" }],
      simulation: "パージでツリーが低くなる",
    },
  ],
  common: ["merge-threshold-fixed", "optimistic-delete"],
};
