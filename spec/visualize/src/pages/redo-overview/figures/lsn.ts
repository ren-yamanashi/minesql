import type { Figure, FigureBox } from "../figure";

export const HEADER = 12;
export const DATA = 496;
export const BLOCK = 512;

/** The LSN of a place in the redo log, from the bytes of data before it. */
export const lsnOf = (data: number): number => Math.floor(data / DATA) * BLOCK + (data % DATA) + HEADER;

const START = { data: 7936 };
const WRITTEN = 600;
const END = { data: START.data + WRITTEN };

/** The LSN of the first log block in the picture. */
const FIRST = 8192;
/** How far from the left edge the first block starts, with one unit of the picture for each byte. */
const LEFT = 48;
const STRIP = { y: 420, height: 90 };

const xOf = (lsn: number): number => LEFT + lsn - FIRST;

/** The header, the data and the checksum of a block, as wide as their bytes. */
const blockAt = (lsn: number): FigureBox[] => {
  const written = Math.min(lsnOf(END.data), lsn + HEADER + DATA) - lsn - HEADER;
  const data: FigureBox[] = [
    {
      x: xOf(lsn + HEADER),
      ...STRIP,
      width: written,
      lines: [`${written} バイト`],
      kind: "full",
    },
  ];
  if (written < DATA)
    data.push({
      x: xOf(lsn + HEADER + written),
      ...STRIP,
      width: DATA - written,
      lines: ["まだ書いていない"],
      kind: "free",
    });
  return [
    { x: xOf(lsn), ...STRIP, width: HEADER, kind: "outside" },
    ...data,
    { x: xOf(lsn + HEADER + DATA), ...STRIP, width: BLOCK - HEADER - DATA, kind: "outside" },
  ];
};

const formulaOf = (name: string, data: number): string =>
  `${name}: d = ${data} なので、${Math.floor(data / DATA)} × ${BLOCK} + ${data % DATA} + ${HEADER} = ${lsnOf(data)}`;

const [start, end] = [lsnOf(START.data), lsnOf(END.data)];
const second = FIRST + BLOCK;
const written = { x: 300, y: 200, height: 60 };

/** How the bytes of a mini-transaction become a range of LSN: the headers and the checksums of the blocks count as well. */
export const lsnFigure: Figure = {
  label: "600 バイトの redo ログレコードが占める LSN の範囲",
  boxes: [
    { ...written, width: WRITTEN, lines: [`mini-transaction の redo ログレコード ${WRITTEN} バイト`], kind: "full" },
    ...blockAt(FIRST),
    ...blockAt(second),
  ],
  lines: [
    { path: `M${written.x} 260 L${xOf(start)} 417`, isPlain: true, isDashed: true },
    { path: `M${written.x + DATA} 260 L${xOf(second) - 4} 417`, isPlain: true, isDashed: true },
    { path: `M${written.x + DATA} 260 L${xOf(second) + HEADER} 417`, isPlain: true, isDashed: true },
    { path: `M${written.x + WRITTEN} 260 L${xOf(end)} 417`, isPlain: true, isDashed: true },
    { path: `M${xOf(start)} 545 V513` },
    { path: `M${xOf(end)} 545 V513` },
  ],
  texts: [
    { x: xOf(FIRST) + BLOCK / 2, y: 408, text: `LSN ${FIRST} からのログブロック`, anchor: "middle" },
    { x: xOf(second) + 180, y: 408, text: `LSN ${second} からのログブロック` },
    { x: xOf(start), y: 564, text: `開始 LSN ${start}`, isStrong: true },
    { x: xOf(end), y: 564, text: `終了 LSN ${end}`, isStrong: true },
    { x: 300, y: 564, text: "細い枠は、ログブロックのヘッダーとチェックサム" },
    { x: LEFT, y: 620, text: "d: redo ログの先頭からのデータのバイト数 (ヘッダーとチェックサムを数えない)" },
    { x: LEFT, y: 646, text: `LSN = floor(d / ${DATA}) × ${BLOCK} + (d mod ${DATA}) + ${HEADER}`, isStrong: true },
    { x: LEFT, y: 680, text: formulaOf("開始 LSN", START.data) },
    { x: LEFT, y: 704, text: formulaOf("終了 LSN", END.data) },
  ],
};
