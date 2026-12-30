import type { ReactNode } from "react";
import { Box, Bracket, Flow, Label, Picture, Stroke } from "../buffer-questions/shapes";
import type { Answer } from "../questions/answer";

const WRITTEN = 513;
const INTERVAL = 256;
const AXIS = 146;

/** Where a value of the counter is on the axis, from the value written on the page to twice the interval above it. */
const placeOf = (value: number) => 34 + ((value - WRITTEN) / (2 * INTERVAL)) * 256;

type Used = { from: number; to: number; by: string };
type MarginProps = { used: Used[]; result: string; label: string };

/** The values handed out before the crash, over the axis with the two values that the startup could begin from. */
function Margin({ used, result, label }: MarginProps) {
  return (
    <Picture width={340} height={236} label={label}>
      <Label x={10} y={18} text="クラッシュの前に払い出した値" anchor="start" />
      {used.map(({ from, to, by }, at) => (
        <g key={by}>
          <Label x={(placeOf(from) + placeOf(to)) / 2} y={48 + at * 44} text={by} />
          <Label x={(placeOf(from) + placeOf(to)) / 2} y={64 + at * 44} text={`${from} から ${to}`} />
          <Bracket from={placeOf(from)} to={placeOf(to)} y={70 + at * 44} />
        </g>
      ))}
      <Stroke d={`M${placeOf(WRITTEN)} ${AXIS} H318`} />
      {[0, 1, 2].map((times) => {
        const value = WRITTEN + times * INTERVAL;
        return (
          <g key={value}>
            <Stroke d={`M${placeOf(value)} ${AXIS - 6} v12`} />
            <Label x={placeOf(value)} y={AXIS + 24} text={`${value}`} />
            <Label
              x={placeOf(value)}
              y={AXIS + 42}
              text={times === 0 ? "ページの値" : `+ ${times === 1 ? "" : "2 × "}256`}
              isMuted
            />
          </g>
        );
      })}
      <Label x={10} y={226} text={result} anchor="start" isStrong />
    </Picture>
  );
}

const STEP = { x: 10, width: 320, height: 32 };

function Repeated(): ReactNode {
  const steps = [
    "起動 1: 513 + 512 = 1025 をページへ書き戻す",
    "1025 から 1100 までを払い出して、クラッシュ",
    "起動 2: 1025 + 512 = 1537 をページへ書き戻す",
    "1537 から払い出す",
  ];
  return (
    <Picture width={340} height={236} label="起動のたびに足した値を書き戻すので、次の起動はその値から足す">
      {steps.map((text, at) => (
        <g key={text}>
          {at > 0 && <Flow d={`M170 ${8 + at * 50 - 18} v15`} />}
          <Box {...STEP} y={8 + at * 50} lines={[text]} kind={at % 2 === 0 ? "disk" : "plain"} />
        </g>
      ))}
      <Label x={10} y={226} text="書き戻さなければ、起動 2 も 1025 から始まる" anchor="start" isStrong />
    </Picture>
  );
}

export const startupMargin: Answer = {
  lead: (
    <p>
      トランザクション ID とトランザクション番号は、1 つのカウンタから払い出す。払い出した値が 256
      の倍数のときだけ、次に払い出す値をページに書く。図では、ページの値が 513 のまま、次の書き込みの前にクラッシュする
    </p>
  ),
  ask: "クラッシュの前に、いくつまで払い出していたか。起動した後に、再びクラッシュするか",
  cases: [
    {
      id: "one-thread",
      when: "ID だけを払い出していた",
      then: "768 まで。256 を足せば重ならない",
      figure: (
        <Margin
          used={[{ from: 513, to: 768, by: "ID を払い出すスレッド" }]}
          result="769 から始めても、重ならない"
          label="768 を払い出したスレッドが書き込みの前にクラッシュしたので、払い出した値は 768 まで"
        />
      ),
      effect: "768 は 256 の倍数なので、ページに書くまで次の ID を払い出さない",
      details: [{ rule: "write-counter" }],
    },
    {
      id: "two-threads",
      when: "ID と番号を、並行して払い出していた",
      then: "1024 まで。2 × 256 を足す",
      figure: (
        <Margin
          used={[
            { from: 513, to: 768, by: "ID を払い出すスレッド" },
            { from: 769, to: 1024, by: "番号を払い出すスレッド" },
          ]}
          result="769 からでは重なり、1025 からなら重ならない"
          label="ID のスレッドが 768 を書く前に、番号のスレッドが 1024 まで払い出したので、2 × 256 を足す"
        />
      ),
      effect: "ID のスレッドが書き終える前でも、番号のスレッドは払い出しを続けられる",
      details: [{ rule: "one-counter" }, { rule: "write-counter" }],
    },
    {
      id: "repeated",
      when: "起動した後に、再びクラッシュする",
      then: "先に書き戻した値に、また足す",
      figure: <Repeated />,
      effect: "書き戻すのは、起動の後に最初の値を払い出す前",
      details: [{ rule: "write-back-at-startup" }],
    },
  ],
  common: ["counter-at-startup"],
};
