import type { Figure, FigureBox } from "../../redo-overview/figure";

const HEIGHT = 52;
const yOf = (at: number): number => 124 + at * 62;

type Row = { operation: string[]; starts: string[]; id: string[]; isListed?: boolean };

const rows: Row[] = [
  { operation: ["BEGIN"], starts: ["トランザクションは始まらない"], id: ["未開始のまま"] },
  { operation: ["ロックなしの SELECT"], starts: ["読み取り専用として始まる"], id: ["ID は 0 のまま、一覧に入らない"] },
  {
    operation: ["SELECT ... FOR SHARE"],
    starts: ["読み取り専用として始まる"],
    id: ["ID は 0 のまま、一覧に入らない", "共有の行ロックを持つ"],
  },
  {
    operation: ["SELECT ... FOR UPDATE"],
    starts: ["読み取り専用として始まり、", "対象の探索で読み書きに切り替わる"],
    id: ["ID を得て、一覧に入る"],
    isListed: true,
  },
  {
    operation: ["UPDATE / DELETE"],
    starts: ["読み取り専用として始まり、", "対象の探索で読み書きに切り替わる"],
    id: ["ID を得て、一覧に入る"],
    isListed: true,
  },
  { operation: ["INSERT"], starts: ["初めから読み書きとして始まる"], id: ["ID を得て、一覧に入る"], isListed: true },
];

const boxesOf = ({ operation, starts, id, isListed }: Row, at: number): FigureBox[] => [
  { x: 40, y: yOf(at), width: 250, height: HEIGHT, lines: operation },
  { x: 350, y: yOf(at), width: 330, height: HEIGHT, lines: starts },
  { x: 740, y: yOf(at), width: 330, height: HEIGHT, lines: id, kind: isListed ? "full" : "free" },
];

const STEP = { y: 584, width: 230, height: 56 };
const steps = [["ロールバックセグメントを", "割り当てる"], ["トランザクション ID を", "払い出す"], ["一覧に入れる"]];

/** What the first operation of a transaction starts, one operation in a row, and the switch under them. */
export const startFigure: Figure = {
  label: "最初の操作ごとの、トランザクションの始まり方と、ID を得るか",
  boxes: [
    ...rows.flatMap(boxesOf),
    ...steps.map((lines, at) => ({ ...STEP, x: 40 + at * 268, lines })),
    { ...STEP, x: 844, width: 236, lines: ["前に作った Read View があれば、", "作成者の ID を書き換える"] },
  ],
  lines: [
    ...rows.flatMap((_, at) => [
      { path: `M290 ${yOf(at) + HEIGHT / 2} H347` },
      { path: `M680 ${yOf(at) + HEIGHT / 2} H737` },
    ]),
    ...[0, 1, 2].map((at) => ({ path: `M${270 + at * 268} ${STEP.y + 28} H${305 + at * 268}` })),
  ],
  texts: [
    { x: 40, y: 102, text: "最初の操作", isStrong: true },
    { x: 350, y: 102, text: "トランザクションの始まり方", isStrong: true },
    { x: 740, y: 102, text: "トランザクション ID と、一覧", isStrong: true },
    {
      x: 40,
      y: 512,
      text: "始まった後に FOR UPDATE、UPDATE / DELETE、INSERT を行っても、そのときに読み書きに切り替わる",
    },
    {
      x: 40,
      y: 536,
      text: "BEGIN の外で行うロックなしの SELECT は、読み取り専用に固定し、読み書きに切り替えない",
    },
    { x: 40, y: 568, text: "読み書きへの切り替え", isStrong: true },
    { x: 40, y: 670, text: "切り替えは、排他の行ロックを取る前に行う" },
    {
      x: 40,
      y: 694,
      text: "Read View の作成者の ID を書き換えるのは、自分の変更が自分の Read View から見えるようにするため",
    },
    { x: 40, y: 718, text: "進行中のトランザクションがあるときに BEGIN をすると、先にそれをコミットする" },
  ],
};
