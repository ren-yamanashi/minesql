import type { Answer } from "../answer";
import { Arrow, Nodes } from "../nodes/nodes";
import { Estimate } from "./estimate";

export const rowEstimate: Answer = {
  ask: "区間の両端へ降りて、間のレコードを最後まで数えられたか",
  cases: [
    {
      id: "counted",
      when: "数え終わった",
      then: "数えた行数を返す",
      figure: (
        <Nodes
          nodes={[{ cells: "10 +20", label: "15 から" }, { cells: "+30 +40" }, { cells: "+50 60", label: "55 まで" }]}
        />
      ),
      effect: "間のページが少なければ、正確に数えられる。結果が 0 なら 1 を返す",
      details: [
        { rule: "count-between" },
        { rule: "add-lower-end" },
        { rule: "add-upper-end" },
        { rule: "add-same-record" },
      ],
    },
    {
      id: "too-many",
      when: "10 ページ読んでも終わらない",
      then: "読んだページの平均で見積もる",
      figure: <Estimate pages={46} counted={954} read={10} />,
      effect: "これを 2 倍にし、上限を当てた値を返す",
      details: [{ rule: "estimate-formula" }, { rule: "estimate-upper-limit" }],
      simulation: "15 から 155 の行数を、途中から見積もる",
    },
    {
      id: "changed",
      when: "降りる間にツリーが変わった",
      then: "初めから降り直す",
      figure: (
        <>
          <Nodes nodes={[{ cells: "1 2 3 4", label: "降りた回数" }]} />
          <Arrow label="4 回とも変わったら" />
          <Nodes nodes={[{ cells: "+10:2", label: "返す行数" }]} />
        </>
      ),
      effect: "4 回降りても変わっていたら、10 を返す",
      details: [{ rule: "estimate-retry" }, { rule: "estimate-retry-limit" }],
    },
  ],
  common: ["range-end-mode", "range-no-end"],
};
