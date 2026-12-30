import type { ReactNode } from "react";
import { Box, Bracket, Flow, Label, Picture, Stroke } from "../buffer-questions/shapes";
import type { Answer } from "../questions/answer";

const RECORD = { y: 92, width: 56, height: 34 };
const LEFT = 10;
const RIGHT = 274;
const LINE = RECORD.y + RECORD.height / 2;

/** `to` is where the insertion goes when it is not straight below. */
type Insertion = { x: number; lines: string[]; to?: number };
type Props = { insertions: Insertion[]; result: string; label: string; children?: ReactNode };

/** Records 10 and 20 with the insertions between them, and `children` as the locks below. */
function Gap({ insertions, result, label, children }: Props) {
  return (
    <Picture width={340} height={206} label={label}>
      <Stroke d={`M${LEFT + RECORD.width} ${LINE} H${RIGHT}`} />
      <Box x={LEFT} {...RECORD} lines={["10"]} kind="memory" />
      <Box x={RIGHT} {...RECORD} lines={["20"]} kind="memory" />
      {insertions.map(({ x, lines, to }) => (
        <g key={x}>
          <Box x={x} y={6} width={88} height={46} lines={lines} kind="thread" />
          <Flow d={`M${x + 44} 52 L${to ?? x + 44} ${LINE - 21}`} />
        </g>
      ))}
      {children}
      <Label x={LEFT} y={196} text={result} anchor="start" isStrong />
    </Picture>
  );
}

function Free() {
  return (
    <Gap
      insertions={[
        { x: 76, lines: ["T1: 13 を挿入", "進む"] },
        { x: 176, lines: ["T2: 17 を挿入", "進む"] },
      ]}
      result="挿入意図ロックを作らない"
      label="ギャップを守るロックが無いので、T1 も T2 も待たずに挿入する"
    />
  );
}

function Guarded() {
  return (
    <Gap
      insertions={[
        { x: 76, lines: ["T1: 13 を挿入", "T3 を待つ"] },
        { x: 176, lines: ["T2: 17 を挿入", "T3 を待つ"] },
      ]}
      result="T1 と T2 は、互いには待たない"
      label="T3 のギャップロックがあるので、T1 も T2 も挿入意図ロックで T3 を待つ"
    >
      <Bracket from={LEFT + RECORD.width} to={RIGHT} y={142} isBelow />
      <Label x={170} y={162} text="T3 のギャップロック" />
    </Gap>
  );
}

function SameKey() {
  return (
    <Gap
      insertions={[
        { x: 76, lines: ["T1: 15 を挿入", "まだ進行中"], to: 156 },
        { x: 176, lines: ["T2: 15 を挿入", "T1 を待つ"], to: 184 },
      ]}
      result="待つのは、挿入より前の重複の検査"
      label="T1 が挿入した 15 に T1 の排他のレコードロックがあるので、T2 は重複の検査で待つ"
    >
      <Box x={142} {...RECORD} lines={["15"]} kind="memory" isMarked />
      <Bracket from={142} to={198} y={142} isBelow />
      <Label x={170} y={162} text="T1 の X のレコードロック" />
    </Gap>
  );
}

export const insertIntention: Answer = {
  lead: (
    <p>
      挿入するトランザクションは、次のレコードのロックを見て、待つときだけ挿入意図ロックを作る。図は主キー 10 と 20
      の間への挿入
    </p>
  ),
  ask: "ほかのトランザクションが、そのギャップを守っているか。挿入するキーは同じか",
  cases: [
    {
      id: "free",
      when: "ギャップを守るロックが無い",
      then: "どちらも待たずに挿入する",
      figure: <Free />,
      effect: "同じギャップの別の位置への挿入は、並行して進む",
      details: [{ rule: "wait-by-kind", part: "rows.挿入意図ロック、挿入意図ロック" }, { rule: "modified-implicit" }],
    },
    {
      id: "guarded",
      when: "ほかのトランザクションが守っている",
      then: "どちらも、守っているトランザクションを待つ",
      figure: <Guarded />,
      effect:
        "T3 は REPEATABLE READ で 10 以上 15 未満を FOR UPDATE で昇順に読み、範囲の終わりを越えた 20 にギャップロックを取っている",
      details: [
        { rule: "wait-by-kind", part: "rows.挿入意図ロック、ギャップロック" },
        {
          rule: "read-lock-kind",
          part: "rows.クラスタ化インデックスを昇順に読む範囲の走査で、範囲の終わりを越えたレコードで止まった",
        },
        { rule: "insert-retry" },
      ],
    },
    {
      id: "same-key",
      when: "一意なインデックスに同じキーを挿入する",
      then: "後の挿入は、先の挿入を待つ",
      figure: <SameKey />,
      effect: "T2 は 15 に S のレコードロックを要求し、T1 の X と衝突する",
      details: [
        { rule: "duplicate-check" },
        { rule: "duplicate-check-locks", part: "rows.クラスタ化インデックス、キーが一致したレコード" },
        { rule: "convert-implicit" },
      ],
      simulation: "同じキーの挿入がデッドロックになる",
    },
  ],
  common: ["kind-conflict"],
};
