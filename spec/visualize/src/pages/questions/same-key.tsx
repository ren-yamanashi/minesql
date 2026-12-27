import type { Answer } from "./answer";
import { Arrow, Incoming, Nodes } from "./nodes/nodes";

export const sameKey: Answer = {
  ask: "挿入する位置の手前に、キーの等しいレコードがあるか",
  cases: [
    {
      id: "live",
      when: "ある (削除マーク無し)",
      then: "重複のエラーにする",
      figure: (
        <>
          <Incoming text="20" />
          <Nodes nodes={[{ cells: "10 20 30 _" }]} />
        </>
      ),
      effect: "ノードは変わらない",
      details: [{ rule: "duplicate-key" }],
    },
    {
      id: "deleted",
      when: "ある (削除マークつき)",
      then: "削除マークを外して使い直す",
      figure: (
        <>
          <Incoming text="20" />
          <Nodes nodes={[{ cells: "10 -20 30 _" }]} />
          <Arrow label="挿入すると" />
          <Nodes nodes={[{ cells: "10 +20 30 _" }]} />
        </>
      ),
      effect: "新しいレコードは挿入しない",
      details: [
        { rule: "insert-equal-key" },
        { rule: "insert-equal-key-delete-marked" },
        { rule: "insert-equal-key-secondary" },
      ],
      next: "purge",
    },
    {
      id: "none",
      when: "無い",
      then: "すぐ後ろに挿入する",
      figure: (
        <>
          <Incoming text="25" />
          <Nodes nodes={[{ cells: "10 20 30 _" }]} />
          <Arrow label="挿入すると" />
          <Nodes nodes={[{ cells: "10 20 +25 30" }]} />
        </>
      ),
      effect: "レコードが 1 つ増える",
      details: [{ rule: "insert-position" }, { rule: "insert-link" }],
      next: "no-room",
    },
  ],
  common: ["unique-key-columns", "clustered-key-is-primary-key"],
};
