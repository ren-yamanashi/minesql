import { Box, Flow, Label, Picture } from "../buffer-questions/shapes";
import type { Answer } from "../questions/answer";

function During() {
  return (
    <Picture
      width={460}
      height={268}
      label="作り直す間の DML は、元のテーブルと行ログに書き、行ログの記録を新しいテーブルに適用する"
    >
      <Box x={10} y={100} width={120} height={44} lines={["ほかの", "トランザクション"]} kind="thread" />
      <Box
        x={190}
        y={10}
        width={260}
        height={56}
        lines={["元のテーブル (名前は t)", "クラスタ化インデックスの B+Tree"]}
        kind="disk"
        isMarked
      />
      <Box x={190} y={100} width={150} height={44} lines={["行ログ"]} kind="memory" isMarked />
      <Box x={190} y={208} width={260} height={50} lines={["新しいテーブル", "名前は、t とは別の名前"]} kind="disk" />
      <Flow d="M70 100 V38 H187" text="挿入・更新・削除" x={76} y={30} anchor="start" />
      <Flow d="M130 122 H187" text="同じ変更" x={157} y={114} />
      <Flow d="M265 144 V205" text="記録を適用する" x={257} y={180} anchor="end" />
      <Flow d="M400 66 V205" text="走査した行を入れる" x={392} y={164} anchor="end" />
    </Picture>
  );
}

const STEPS = [
  "1. 行ログの残りを、新しいテーブルに適用する",
  "2. 元のテーブルの、動的メタデータの控えの削除を DDL ログに記録する",
  "3. 元のテーブルを、別の名前に変える",
  "4. 新しいテーブルを、t に変える",
  "5. 元のテーブルを削除する",
];

function After() {
  return (
    <Picture width={460} height={268} label="コミットの段で名前を入れ替えた後の DML は、新しいテーブルにだけ書く">
      <Label x={20} y={22} text="コミットの段 (DML を止めて行う)" anchor="start" isStrong />
      <Box x={10} y={32} width={440} height={112} />
      {STEPS.map((step, at) => (
        <Label key={step} x={22} y={52 + at * 20} text={step} anchor="start" />
      ))}
      <Flow d="M70 144 V175" text="DML を再び受け付ける" x={78} y={164} anchor="start" />
      <Box x={10} y={178} width={120} height={44} lines={["ほかの", "トランザクション"]} kind="thread" />
      <Flow d="M130 200 H257" text="挿入・更新・削除" x={193} y={192} />
      <Box x={260} y={178} width={190} height={44} lines={["新しいテーブル", "名前は t"]} kind="disk" isMarked />
      <Box x={260} y={234} width={190} height={28} lines={["行ログは、もう無い"]} kind="off" />
    </Picture>
  );
}

export const rebuildWrites: Answer = {
  lead: (
    <p>
      図の DDL は、テーブル t の主キーを変え、ほかのトランザクションの書き込みを止めずに、INPLACE
      でテーブルを作り直す。その間に、ほかのトランザクションが t
      の行を挿入・更新・削除する。太枠の箱は、その変更の書き先。元のテーブルは、下の規則では「古いテーブル」とも書く
    </p>
  ),
  ask: "行を変えるのは、新旧のテーブルの名前を入れ替える前か、後か",
  cases: [
    {
      id: "during",
      when: "入れ替える前 (作り直す間)",
      then: "元のテーブルと、行ログの両方に書く",
      figure: <During />,
      effect: "新しいテーブルには直接書かず、行ログの記録を後から適用する",
      details: [
        { rule: "row-log-of-rebuild" },
        { rule: "apply-row-log", part: "rows.テーブルの作り直し" },
        { rule: "row-log-limit" },
      ],
      simulation: "ADD COLUMN の作り直しの間に、挿入、更新、削除する",
    },
    {
      id: "after",
      when: "入れ替えた後",
      then: "新しいテーブルにだけ書く",
      figure: <After />,
      effect: "DML を止めて行ログの残りを適用するので、作り直す間の変更はすべて新しいテーブルに入っている",
      details: [{ rule: "commit-rebuild" }, { rule: "inplace-ddl-log" }],
      simulation: "ADD COLUMN の作り直しが終わった後に、挿入、更新、削除する",
    },
  ],
  common: [],
};
