import { Box, Flow, Label, Picture } from "../buffer-questions/shapes";
import type { Answer } from "../questions/answer";

/** The widths in MiB of extensions one after another, each as long as its width. */
function Widths({ widths, waits, label }: { widths: number[]; waits: string; label: string }) {
  return (
    <Picture width={460} height={widths.length * 44 + 26} label={label}>
      {widths.map((width, at) => (
        <g key={width}>
          <Label x={64} y={27 + at * 44} text={`${at + 1} 回目`} anchor="end" />
          <Box x={76} y={8 + at * 44} width={width * 4} height={28} lines={[`${width}`]} kind="disk" />
          {at > 0 && <Flow d={`M400 ${22 + (at - 1) * 44} V${18 + at * 44}`} />}
          {at > 0 && <Label x={410} y={24 + (at - 0.5) * 44} text={waits} anchor="start" isMuted />}
        </g>
      ))}
      <Label x={76} y={widths.length * 44 + 18} text="伸ばす幅 (MiB)" anchor="start" isMuted />
    </Picture>
  );
}

export const undoGrowth: Answer = {
  ask: "前に伸ばしてから、どれだけたったか",
  cases: [
    {
      id: "soon",
      when: "100 ミリ秒未満",
      then: "幅を 2 倍にする",
      figure: <Widths widths={[16, 32, 64]} waits="50 ms" label="続けて伸ばすと、幅は 16、32、64 MiB と増える" />,
      effect: "続けて伸ばすほど、1 回で確保する領域が大きくなる",
      details: [{ rule: "undo-extend-width", part: "rows.100 ミリ秒未満" }],
    },
    {
      id: "later",
      when: "100 ミリ秒以上",
      then: "幅を半分にする",
      figure: <Widths widths={[64, 32, 16]} waits="1 秒" label="間を空けて伸ばすと、幅は 64、32、16 MiB と減る" />,
      effect: "幅は、初めの 16 MiB より小さくならない",
      details: [{ rule: "undo-extend-width", part: "rows.100 ミリ秒以上" }],
    },
  ],
  common: ["extend-undo"],
};
