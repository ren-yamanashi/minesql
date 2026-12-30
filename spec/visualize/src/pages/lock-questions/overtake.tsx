import { Box, Flow, Label, Picture } from "../buffer-questions/shapes";
import type { Answer } from "../questions/answer";

const WIDTH = 276;
const HEIGHT = 40;
const EDGE = 10 + WIDTH;
const GRANTED = 28;
const WAITING = 78;
const REQUEST = 146;

const middle = (y: number) => y + HEIGHT / 2;

type Props = { request: string; waitsFor?: "T2"; result: string; label: string };

/** The wait queue of record 20 with T1 and T2 in it, the request below it, and who waits for whom at the right. */
function Queue({ request, waitsFor, result, label }: Props) {
  const outcome = waitsFor === undefined ? "付与する" : `${waitsFor} を待つ`;
  return (
    <Picture width={340} height={222} label={label}>
      <Label x={10} y={18} text="レコード 20 の待機キュー" anchor="start" />
      <Box
        x={10}
        y={GRANTED}
        width={WIDTH}
        height={HEIGHT}
        lines={["T1: S のレコードロック", "付与済み"]}
        kind="memory"
      />
      <Box x={10} y={WAITING} width={WIDTH} height={HEIGHT} lines={["T2: X のネクストキーロック", "T1 を待つ"]} />
      <Flow d={`M${EDGE} ${middle(WAITING)} h24 V${middle(GRANTED)} H${EDGE + 3}`} />
      <Label x={10} y={138} text="新しい要求" anchor="start" />
      <Box x={10} y={REQUEST} width={WIDTH} height={HEIGHT} lines={[request, outcome]} isMarked />
      {waitsFor !== undefined && <Flow d={`M${EDGE} ${middle(REQUEST)} h40 V${middle(WAITING) + 10} H${EDGE + 3}`} />}
      <Label x={10} y={212} text={result} anchor="start" isStrong />
    </Picture>
  );
}

export const overtake: Answer = {
  lead: (
    <p>
      図では、T1 がレコード 20 に S のレコードロックを持ち、T2 は T1 を待っている。ここで見るのは、T2
      が待っている間に来た要求が待つかどうか。待っているロックに付与する順は、重みで決まる
    </p>
  ),
  ask: "待っているロックを止めているのは、要求するトランザクションか。何を要求するか",
  cases: [
    {
      id: "blocker",
      when: "止めているトランザクションが、X を要求する",
      then: "待っているロックを追い越す",
      figure: (
        <Queue
          request="T1: X のレコードロックを要求"
          result="T1 は、T2 を待たない"
          label="T2 を止めているのは T1 なので、T1 の X の要求は T2 を追い越す"
        />
      ),
      effect: "付与済みのロックとは衝突しないので、すぐに得る",
      details: [{ rule: "overtake-waiting-x" }, { rule: "overtake-creates-lock" }],
    },
    {
      id: "other",
      when: "ほかのトランザクションが、衝突する要求をする",
      then: "待っているロックの後で待つ",
      figure: (
        <Queue
          request="T3: S のレコードロックを要求"
          waitsFor="T2"
          result="T1 の S とは両立するが、T2 の X と衝突する"
          label="T3 の S の要求は、待っている T2 の X と衝突するので待つ"
        />
      ),
      effect: "付与済みのロックと両立しても、追い越せない",
      details: [{ rule: "mode-compatibility", part: "rows.S、X" }],
    },
    {
      id: "insert",
      when: "止めているトランザクションが、20 の前に挿入する",
      then: "追い越せずに待つ",
      figure: (
        <Queue
          request="T1: 15 の挿入で、挿入意図ロックを要求"
          waitsFor="T2"
          result="T1 と T2 が、互いに待つ"
          label="T1 の挿入意図ロックは、待っている T2 のネクストキーロックを待ち、デッドロックになる"
        />
      ),
      effect: "追い越せるのは、X のレコードロックかネクストキーロックの要求だけなので、デッドロックになる",
      details: [{ rule: "wait-by-kind", part: "rows.挿入意図ロック、ネクストキーロック" }],
    },
  ],
  common: ["conflict-check", "conflict-counts-waiting", "same-transaction-no-conflict"],
};
