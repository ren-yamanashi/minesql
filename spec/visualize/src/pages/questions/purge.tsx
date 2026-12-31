import type { Answer } from "./answer";
import { Arrow, Nodes } from "./nodes/nodes";

export const purge: Answer = {
  ask: "削除マークを付けた後、そのレコードはどうなったか",
  cases: [
    {
      id: "visible",
      when: "まだ読むトランザクションがいる",
      then: "削除マークを付けたまま残す",
      figure: <Nodes nodes={[{ cells: "10 -20 30" }]} />,
      effect: "削除の操作は、レコードを消さない",
      details: [{ rule: "delete-mark-clustered" }],
    },
    {
      id: "invisible",
      when: "どこからも見えなくなった",
      then: "パージが消す",
      figure: (
        <>
          <Nodes nodes={[{ cells: "10 -20 30" }]} />
          <Arrow label="パージすると" />
          <Nodes nodes={[{ cells: "10 _ 30" }]} />
        </>
      ),
      effect: "削除で空いた領域は、後の挿入で使い直せる",
      details: [
        { rule: "purge-unchanged-only", part: "cases.1" },
        { rule: "free-list-push" },
        { rule: "last-insert-reset" },
        { rule: "recreate-keeps" },
        { rule: "max-trx-id-on-recreate" },
      ],
      simulation: "パージで左の兄弟ノードへマージ",
      next: "merge-when",
    },
    {
      id: "reused",
      when: "挿入で使い直された",
      then: "パージは消さない",
      figure: (
        <>
          <Nodes nodes={[{ cells: "10 -20 30" }]} />
          <Arrow label="20 を挿入すると" />
          <Nodes nodes={[{ cells: "10 +20 30" }]} />
        </>
      ),
      effect: "削除マークの後に変更されている",
      details: [
        { rule: "purge-unchanged-only", part: "otherwise" },
        {
          rule: "purge-recheck-after-switch",
          figure: (
            <div className="cases-figure">
              <Nodes nodes={[{ cells: "10 -20 30", label: "楽観モードで消せず、ラッチを解放する" }]} />
              <Arrow label="その間に 20 を挿入すると" />
              <Nodes nodes={[{ cells: "10 +20 30", label: "ラッチを取り直した後の判定で、消さないと決まる" }]} />
            </div>
          ),
        },
      ],
      next: "same-key",
    },
  ],
  common: [],
};
