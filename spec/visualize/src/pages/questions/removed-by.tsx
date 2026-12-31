import type { Answer } from "./answer";
import { Arrow, Nodes } from "./nodes/nodes";

export const removedBy: Answer = {
  ask: "何が、レコードを消すよう要求したか",
  cases: [
    {
      id: "purge",
      when: "パージ",
      then: "削除マークの付いたレコードを消す",
      figure: (
        <>
          <Nodes nodes={[{ cells: "10 -20 30" }]} />
          <Arrow label="パージすると" />
          <Nodes nodes={[{ cells: "10 _ 30" }]} />
        </>
      ),
      effect: "どこからも見えなくなったレコードを消す",
      details: [{ rule: "purge-unchanged-only" }],
      simulation: "パージで左の兄弟ノードへマージ",
      next: "purge",
    },
    {
      id: "rollback",
      when: "ロールバック",
      then: "パージと同じ手順でレコードを消す",
      figure: (
        <>
          <Nodes nodes={[{ cells: "10 +20 30", label: "20 を挿入した" }]} />
          <Arrow label="挿入をロールバックすると" />
          <Nodes nodes={[{ cells: "10 _ 30" }]} />
        </>
      ),
      effect: "ノードがアンダーフローすれば、兄弟ノードとのマージもする",
      details: [{ rule: "rollback-delete" }],
      next: "merge-when",
    },
  ],
  common: [],
};
