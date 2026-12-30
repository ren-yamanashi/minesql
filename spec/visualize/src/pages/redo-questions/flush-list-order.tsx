import { Box, Bracket, Flow, Label, Picture } from "../buffer-questions/shapes";
import type { Answer } from "../questions/answer";

const WINDOW = 2;
const LEFT = 20;
const MIB = 130;

const placeOf = (mib: number) => LEFT + mib * MIB;

type Props = { start: number; result: string; label: string };

/** Two mini-transactions on the redo log. The start of B is `start` MiB after that of A, which has not added its block. */
function TwoCommits({ start, result, label }: Props) {
  const isWithin = start < WINDOW;
  const b = placeOf(start) + 46;
  return (
    <Picture width={460} height={262} label={label}>
      <Label x={LEFT} y={18} text="ログバッファの領域 (横の軸は LSN)" anchor="start" />
      <Box x={placeOf(0)} y={28} width={92} height={44} lines={["A の領域", "コピー中"]} kind="thread" />
      <Box x={placeOf(start)} y={28} width={92} height={44} lines={["B の領域", "コピー済み"]} kind="memory" />
      <Bracket from={placeOf(0)} to={placeOf(WINDOW)} y={90} isBelow />
      <Label x={placeOf(0.45)} y={110} text="前後を許す幅 2 MiB" />
      <Flow
        d={`M${b} 72 V161`}
        text={isWithin ? "A より先に入れる" : "まだ入れない"}
        x={b + (isWithin ? 8 : -8)}
        y={132}
        anchor={isWithin ? "start" : "end"}
        isStruck={!isWithin}
      />
      <Label x={LEFT} y={154} text="フラッシュリスト" anchor="start" />
      <Box
        x={LEFT}
        y={164}
        width={420}
        height={44}
        lines={[isWithin ? "B が変えたページのブロック" : "A も B も、まだ入っていない"]}
        kind={isWithin ? "dirty" : "off"}
      />
      <Label x={LEFT} y={246} text={result} anchor="start" isStrong />
    </Picture>
  );
}

export const flushListOrder: Answer = {
  lead: (
    <p>
      mini-transaction は、redo
      ログレコードをログバッファへコピーした後に、変えたページのブロックをフラッシュリストに入れる。図では、A
      より前の変更はすべて入れ終わり、A はコピーの途中で、B は A より先にコピーを終えた
    </p>
  ),
  ask: "B の開始 LSN は、フラッシュリストへの追加が済んだ変更の LSN (図では A の開始 LSN) からどれだけ離れているか",
  cases: [
    {
      id: "within",
      when: "2 MiB より近い",
      then: "A より先に入れてよい",
      figure: (
        <TwoCommits
          start={1.2}
          result="A のブロックは、B の後から入る"
          label="B の開始 LSN は幅の中にあるので、A を待たずにブロックを入れる"
        />
      ),
      effect: "フラッシュリストの並びが、変更の LSN の順と違ってよい",
      details: [{ rule: "wait-flush-order-window" }],
      simulation: "フラッシュリストに入る順が前後する",
    },
    {
      id: "beyond",
      when: "2 MiB 以上離れている",
      then: "追加が進むまで待つ",
      figure: (
        <TwoCommits
          start={2.4}
          result="A のブロックが入った後に、B のブロックを入れる"
          label="B の開始 LSN は幅の外にあるので、A のブロックが入るまで待つ"
        />
      ),
      effect: "先の変更が追加されて、B の開始 LSN までの差が 2 MiB より小さくなると、B も入れる",
      details: [{ rule: "wait-flush-order-window" }],
    },
  ],
  common: ["flush-order-window", "concurrent-copy"],
};
