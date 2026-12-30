import type { Figure } from "../../redo-overview/figure";

const LEFT = 330;
const RIGHT = 840;
const HEIGHT = 44;

type Case = {
  y: number;
  /** Where the two LSN are on the strip. */
  flush: number;
  checkpoint: number;
  hasRecordsAfter: boolean;
  when: readonly string[];
  isNeeded: boolean;
};

const cases: readonly Case[] = [
  {
    y: 200,
    flush: 660,
    checkpoint: 660,
    hasRecordsAfter: false,
    when: ["2 つの LSN が同じで、", "チェックポイントの LSN より後に", "redo ログレコードが無い"],
    isNeeded: false,
  },
  {
    y: 380,
    flush: 430,
    checkpoint: 600,
    hasRecordsAfter: true,
    when: ["2 つの LSN が違う"],
    isNeeded: true,
  },
  {
    y: 560,
    flush: 600,
    checkpoint: 600,
    hasRecordsAfter: true,
    when: ["2 つの LSN が同じでも、", "チェックポイントの LSN より後に", "redo ログレコードがある"],
    isNeeded: true,
  },
];

/** The two conditions of the judgment as places on the redo log. */
export const judgeFigure: Figure = {
  label: "2 つの LSN と redo ログレコードから決まる、クラッシュリカバリの要否",
  boxes: cases.flatMap(({ y, checkpoint, hasRecordsAfter, isNeeded }) => [
    {
      x: LEFT,
      y,
      width: checkpoint - LEFT,
      height: HEIGHT,
      lines: ["より前の redo ログレコード"],
      kind: "full" as const,
    },
    {
      x: checkpoint,
      y,
      width: RIGHT - checkpoint,
      height: HEIGHT,
      lines: [hasRecordsAfter ? "より後の redo ログレコード" : "何も無い"],
      kind: hasRecordsAfter ? ("full" as const) : ("free" as const),
    },
    {
      x: 900,
      y: y - 8,
      width: 180,
      height: 60,
      lines: isNeeded ? ["クラッシュリカバリが", "要る"] : ["クラッシュリカバリは", "要らない"],
    },
  ]),
  lines: cases.flatMap(({ y, flush, checkpoint }) => [
    { path: `M${flush} ${y - 28} V${y - 3}` },
    { path: `M${checkpoint} ${y + HEIGHT + 28} V${y + HEIGHT + 3}` },
    { path: `M${RIGHT} ${y + HEIGHT / 2} H897` },
  ]),
  texts: [
    ...cases.flatMap(({ y, flush, checkpoint, when }) => [
      ...when.map((text, at) => ({ x: 40, y: y + 27 - (when.length - 1) * 10 + at * 20, text, isStrong: true })),
      { x: flush, y: y - 34, text: "フラッシュ LSN", anchor: "middle" as const },
      { x: checkpoint, y: y + HEIGHT + 44, text: "チェックポイントの LSN", anchor: "middle" as const },
    ]),
    {
      x: 40,
      y: 708,
      text: "要ると判定したら、コピーでページを直す準備をし、クラッシュリカバリの間にダーティーページを書き出すスレッドを始める",
    },
  ],
};
