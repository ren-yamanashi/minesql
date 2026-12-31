import { Box, Label, Picture, Stroke } from "../buffer-questions/shapes";

const LEFT = 10;
const BYTES_PER_CHARACTER = 4;
const ROW = 96;
const LIMIT = LEFT + 255.5;

const CASES = [
  { from: 50, to: 60, text: "伸ばして、255 バイト以下のまま: INPLACE" },
  { from: 60, to: 70, text: "伸ばして、255 バイト以下から 256 バイト以上に変わる: COPY" },
  { from: 60, to: 50, text: "縮める: COPY" },
];

function Bar({ characters, y, when }: { characters: number; y: number; when: string }) {
  const bytes = characters * BYTES_PER_CHARACTER;
  return (
    <>
      <Box x={LEFT} y={y} width={bytes} height={24} lines={[`VARCHAR(${characters})、${bytes} バイト`]} kind="memory" />
      <Label x={305} y={y + 16} text={when} anchor="start" isMuted />
    </>
  );
}

/** The largest sizes before and after three changes, one pixel a byte, against the line between 255 and 256 bytes. */
export function VarcharLengths() {
  return (
    <Picture
      width={400}
      height={CASES.length * ROW + 20}
      label="VARCHAR(50) から VARCHAR(60) に伸ばす変更は INPLACE になり、255 バイト以下から 256 バイト以上に変わる変更と縮める変更は COPY になる"
    >
      <Label x={LIMIT} y={14} text="255 バイト" />
      {CASES.map(({ from, to, text }, at) => (
        <g key={text}>
          <Label x={LEFT} y={38 + at * ROW} text={text} anchor="start" isStrong />
          <Bar characters={from} y={48 + at * ROW} when="変更前" />
          <Bar characters={to} y={76 + at * ROW} when="変更後" />
          <Stroke d={`M${LIMIT} ${44 + at * ROW} v60`} isMarked />
        </g>
      ))}
    </Picture>
  );
}
