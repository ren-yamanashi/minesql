import { Box, Flow, Label, Picture, Stroke } from "../buffer-questions/shapes";
import type { Answer } from "../questions/answer";

const LEFT = 10;
const BYTES_PER_CHARACTER = 4;

type Props = { from: number; to: number; prefix: string[]; result: string; label: string };

/** The largest sizes before and after the change, one pixel a byte, against the line between 255 and 256 bytes. */
function Lengths({ from, to, prefix, result, label }: Props) {
  const bar = (characters: number, y: number) => {
    const bytes = characters * BYTES_PER_CHARACTER;
    return (
      <Box x={LEFT} y={y} width={bytes} height={28} lines={[`VARCHAR(${characters})、${bytes} バイト`]} kind="memory" />
    );
  };
  return (
    <Picture width={340} height={262} label={label}>
      <Label x={LEFT + 255.5} y={14} text="255 バイト" />
      <Label x={LEFT} y={36} text="変更前の最大のバイト数" anchor="start" />
      {bar(from, 42)}
      <Label x={LEFT} y={92} text="変更後の最大のバイト数" anchor="start" />
      {bar(to, 98)}
      <Stroke d={`M${LEFT + 255.5} 20 V134`} isMarked />
      <Flow d="M170 138 V153" />
      <Box x={LEFT} y={156} width={320} height={44} lines={prefix} />
      <Flow d="M170 200 V217" />
      <Box x={LEFT} y={220} width={320} height={34} lines={[result]} isMarked />
    </Picture>
  );
}

const SAME_PREFIX = ["値の長さを表すバイト数は変わらない", "1 バイトのまま"];
const COPIED = "COPY で、行を中間テーブルにコピーする";

export const varcharLength: Answer = {
  lead: (
    <p>
      図の ALTER TABLE は、MODIFY COLUMN で VARCHAR の長さだけを変える。文字セットは utf8mb4 で、1 文字は最大 4
      バイトなので、VARCHAR(60) の最大のバイト数は 60 × 4 = 240 バイト
    </p>
  ),
  ask: "最大のバイト数を伸ばすか、縮めるか。伸ばすなら、255 バイトをまたぐか",
  cases: [
    {
      id: "across",
      when: "伸ばして、255 バイトをまたぐ",
      then: "行をコピーする",
      figure: (
        <Lengths
          from={60}
          to={70}
          prefix={["値の長さを表すバイト数が変わる", "1 バイト → 値の長さにより 1 か 2 バイト"]}
          result={COPIED}
          label="240 バイトから 280 バイトに伸ばすと 255 バイトをまたぐので、行をコピーする"
        />
      ),
      effect: "またぐのは、255 バイト以下から 256 バイト以上に変わるとき",
      details: [{ rule: "alter-method", part: "rows.`MODIFY COLUMN` による型の変更" }],
    },
    {
      id: "within",
      when: "伸ばすが、255 バイトをまたがない",
      then: "行をコピーしない",
      figure: (
        <Lengths
          from={50}
          to={60}
          prefix={SAME_PREFIX}
          result="INPLACE で、定義の長さだけを書き換える"
          label="200 バイトから 240 バイトに伸ばしても 255 バイトをまたがないので、定義だけを書き換える"
        />
      ),
      effect: "変更前から 256 バイト以上のときも、伸ばすだけならコピーしない",
      details: [
        {
          rule: "alter-method",
          part: "rows.`MODIFY COLUMN` で VARCHAR の最大のバイト数を伸ばすだけの変更",
        },
      ],
    },
    {
      id: "shrink",
      when: "縮める",
      then: "行をコピーする",
      figure: (
        <Lengths
          from={60}
          to={50}
          prefix={SAME_PREFIX}
          result={COPIED}
          label="240 バイトから 200 バイトに縮めると、255 バイトをまたがなくても、行をコピーする"
        />
      ),
      effect: "255 バイトをまたがなくても、縮めるなら INPLACE にしない",
      details: [{ rule: "alter-method", part: "rows.`MODIFY COLUMN` による型の変更" }],
    },
  ],
  common: ["varchar-length"],
};
