import { Box, Bracket, Label, Picture, Stroke } from "../buffer-questions/shapes";
import type { Answer } from "../questions/answer";

const LEFT = 10;
const TOP = 44;
const HEIGHT = 48;

type Part = { width: number; lines: string[]; kind: "disk" | "memory" | "dirty" | "off" };
type Tick = { at: number; text: string };

/** `written` is the first and the last part of the one write. */
type Props = { parts: Part[]; ticks: Tick[]; written: [number, number]; result: string; label: string };

/** A part of a redo log file from left to right, with what one write covers of it. */
function Write({ parts, ticks, written: [first, last], result, label }: Props) {
  const startOf = (part: number) => LEFT + parts.slice(0, part).reduce((sum, { width }) => sum + width, 0);
  return (
    <Picture width={340} height={190} label={label}>
      <Label x={(startOf(first) + startOf(last + 1)) / 2} y={20} text="1 回で書く範囲" />
      <Bracket from={startOf(first)} to={startOf(last + 1)} y={30} />
      {parts.map(({ width, lines, kind }, at) => (
        <Box
          key={lines.join("")}
          x={startOf(at)}
          y={TOP}
          width={width}
          height={HEIGHT}
          lines={lines}
          kind={kind}
          isMarked={kind === "dirty"}
        />
      ))}
      {ticks.map(({ at, text }) => (
        <g key={text}>
          <Stroke d={`M${startOf(at)} ${TOP + HEIGHT} v10`} />
          <Label x={startOf(at)} y={TOP + HEIGHT + 26} text={text} />
        </g>
      ))}
      <Label x={LEFT} y={172} text={result} anchor="start" isStrong />
    </Picture>
  );
}

const WRITTEN: Part = { width: 86, lines: ["書き込み済み"], kind: "disk" };
const DATA: Part = { width: 60, lines: ["書く分"], kind: "memory" };

export const writePadding: Answer = {
  lead: (
    <p>
      書き込みのスレッドは、redo ログファイルを 8192 バイト (既定)
      ごとの区切りで分け、まだ埋めて書いていない範囲に書き始めるときは、次の区切りまで 0
      で埋めて書く。ファイルシステムが書き込みの前に既存の内容を読むのを防ぐため。図の「書く分」は、1 つのログブロック
      (512 バイト) に収まり、その途中で終わる。図の幅は、バイト数に比例しない
    </p>
  ),
  ask: "すでに埋めて書いた範囲の、どこから書き始めるか。次の区切りは、ファイルの末尾か",
  cases: [
    {
      id: "outside",
      when: "範囲の外で、末尾でない",
      then: "次の区切りまで埋める",
      figure: (
        <Write
          parts={[WRITTEN, DATA, { width: 150, lines: ["0 で埋める分"], kind: "dirty" }]}
          ticks={[
            { at: 1, text: "区切り" },
            { at: 3, text: "次の区切り" },
          ]}
          written={[1, 2]}
          result="この後は、次の区切りまでが埋めて書いた範囲"
          label="書く分の後ろを、次の区切りまで 0 で埋めて、1 回で書く"
        />
      ),
      effect: "書く分より広く書く",
      details: [{ rule: "write-ahead-padding" }],
    },
    {
      id: "inside",
      when: "範囲の中",
      then: "ログブロックの終わりまで埋める",
      figure: (
        <Write
          parts={[
            WRITTEN,
            DATA,
            { width: 34, lines: ["0"], kind: "dirty" },
            { width: 116, lines: ["前に埋めて", "書いた分"], kind: "off" },
          ]}
          ticks={[
            { at: 3, text: "ログブロックの終わり" },
            { at: 4, text: "次の区切り" },
          ]}
          written={[1, 2]}
          result="前に埋めて書いた分の残りは、書き直さない"
          label="書く分の後ろを、ログブロックの終わりまで 0 で埋めて書く"
        />
      ),
      effect: "ログブロックの大きさ (512 バイト) の単位で書くための分だけを埋める",
      details: [{ rule: "write-ahead-padding" }],
    },
    {
      id: "file-end",
      when: "範囲の外で、末尾",
      then: "ファイルの末尾まで埋める",
      figure: (
        <Write
          parts={[
            WRITTEN,
            DATA,
            { width: 86, lines: ["0 で埋める分"], kind: "dirty" },
            { width: 84, lines: ["次のファイル"], kind: "off" },
          ]}
          ticks={[
            { at: 1, text: "最後の区切り" },
            { at: 3, text: "ファイルの末尾" },
          ]}
          written={[1, 2]}
          result="次のファイルには書かない"
          label="書く分の後ろを、ファイルの末尾まで 0 で埋めて書く"
        />
      ),
      effect: "埋める範囲は、ファイルの末尾を超えない",
      details: [{ rule: "write-ahead-padding" }],
    },
  ],
  common: ["write-ahead-config"],
};
