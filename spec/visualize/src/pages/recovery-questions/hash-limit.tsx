import { Box, Flow, Label, Picture } from "../buffer-questions/shapes";
import type { Answer } from "../questions/answer";

const STEP = 58;
const BOX = { x: 20, width: 330, height: 40 };

/** `repeated` is the last of the steps that are repeated from the first one. */
type Props = { steps: string[][]; repeated?: number; label: string };

function Steps({ steps, repeated, label }: Props) {
  const middleOf = (at: number) => 10 + at * STEP + BOX.height / 2;
  return (
    <Picture width={460} height={284} label={label}>
      {steps.map((lines, at) => (
        <g key={lines[0]}>
          {at > 0 && <Flow d={`M185 ${10 + (at - 1) * STEP + BOX.height} v15`} />}
          <Box {...BOX} y={10 + at * STEP} lines={lines} kind={at === 0 ? "disk" : "memory"} />
        </g>
      ))}
      {repeated !== undefined && (
        <>
          <Flow d={`M350 ${middleOf(repeated)} H376 V${middleOf(0)} H353`} />
          <Label x={384} y={middleOf(repeated / 2)} text="終わりまで" anchor="start" />
          <Label x={384} y={middleOf(repeated / 2) + 16} text="繰り返す" anchor="start" />
        </>
      )}
    </Picture>
  );
}

export const hashLimit: Answer = {
  lead: (
    <p>
      読んだ redo
      ログレコードは、ページごとのハッシュに集めてから適用する。ハッシュの大きさには、バッファプールの大きさで決まる上限がある。図では、バッファプールが
      128 MiB でページの大きさが 16 KiB なので、上限は 124 MiB
    </p>
  ),
  ask: "redo ログを読む途中で、ハッシュの大きさが上限を超えたか",
  cases: [
    {
      id: "within",
      when: "超えない",
      then: "終わりまで読んでから、1 回で適用する",
      figure: (
        <Steps
          steps={[["redo ログを、終わりまで読んで集める", "ハッシュは 90 MiB"], ["集めた分を、すべてページに適用する"]]}
          label="終わりまで集めても 90 MiB なので、適用は 1 回で済む"
        />
      ),
      effect: "同じページに適用する redo ログレコードが、すべて集まっている",
      details: [{ rule: "collect-by-page" }],
    },
    {
      id: "over",
      when: "超えた",
      then: "集めた分をいったん適用してから、続きを読む",
      figure: (
        <Steps
          steps={[
            ["redo ログを読んで集める", "ハッシュが 124 MiB を超えたら、読むのを止める"],
            ["集めた分を、ページに適用する"],
            ["ダーティーページを、すべて書き出す"],
            ["ハッシュとバッファプールを空にする"],
            ["終わりまで読んだら、残りをページに適用する"],
          ]}
          repeated={3}
          label="上限を超えるたびに、集めた分を適用してハッシュを空にし、続きを読む"
        />
      ),
      effect: "redo ログの大きさが上限を超えていても、終わりまで適用できる",
      details: [{ rule: "hash-full" }],
    },
  ],
  common: ["hash-limit", "hash-reserve"],
};
