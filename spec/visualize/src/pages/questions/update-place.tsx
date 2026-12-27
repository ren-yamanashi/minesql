import type { Answer } from "./answer";
import { Arrow, Nodes } from "./nodes/nodes";

export const updatePlace: Answer = {
  ask: "更新で何が変わるか",
  cases: [
    {
      id: "same-size",
      when: "どのカラムも大きさは同じ",
      then: "その場で書き換える",
      figure: (
        <>
          <Nodes nodes={[{ cells: "10 20 30 _" }]} />
          <Arrow label="更新すると" />
          <Nodes nodes={[{ cells: "10 +20 30 _" }]} />
        </>
      ),
      effect: "レコードの場所は変わらない",
      details: [{ rule: "update-keeps-structure" }],
    },
    {
      id: "other-size",
      when: "大きさが変わる",
      then: "消してから、同じ位置に挿入し直す",
      figure: (
        <>
          <Nodes nodes={[{ cells: "10 20 30 _" }]} />
          <Arrow label="更新すると" />
          <Nodes nodes={[{ cells: "10 +20:2 30" }]} />
        </>
      ),
      effect: "ノードに入らなければ、分割する",
      details: [
        { rule: "optimistic-update" },
        { rule: "optimistic-update-reorganize" },
        { rule: "update-switch-to-pessimistic" },
      ],
      simulation: "60 を大きくする更新で分割",
      next: "split-point",
    },
    {
      id: "key",
      when: "キーが変わる",
      then: "削除マークを付け、別に挿入する",
      figure: (
        <>
          <Nodes nodes={[{ cells: "10 20 30 _" }]} />
          <Arrow label="20 を 35 に更新すると" />
          <Nodes nodes={[{ cells: "10 -20 30 +35" }]} />
        </>
      ),
      effect: "古いレコードは、パージが後で消す",
      details: [{ rule: "update-primary-key" }, { rule: "update-secondary-key" }],
      next: "purge",
    },
  ],
  common: [],
};
