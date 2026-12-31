import type { Figure, FigureBox } from "../../redo-overview/figure";

const LOG = { width: 100, height: 50 };
const LIMIT = 530;

/** The undo logs of both segments on one scale of the transaction numbers. */
const logAt = (y: number, x: number, number: number, order: number): FigureBox => ({
  ...LOG,
  x,
  y,
  lines: [`番号 ${number}`, order === 0 ? "読まない" : `${order} 番目に読む`],
  kind: order === 0 ? "free" : "full",
});

/** The coordinator reads over both segments up to the limit, and the coordinator and the workers remove what no Read View needs. */
export const purgeFigure: Figure = {
  label: "パージが undo ログを読む順と、消すレコード",
  boxes: [
    { x: 40, y: 124, width: 620, height: 104, name: "ロールバックセグメント", kind: "area" },
    logAt(166, 60, 102, 1),
    logAt(166, 300, 105, 3),
    logAt(166, 420, 106, 4),
    { x: 40, y: 250, width: 620, height: 104, name: "ロールバックセグメント", kind: "area" },
    logAt(292, 180, 103, 2),
    logAt(292, 540, 108, 0),
    { x: 780, y: 144, width: 260, height: 64, name: "コーディネーター", lines: ["番号の小さい順に読む"] },
    { x: 780, y: 290, width: 120, height: 50, name: "ワーカー" },
    { x: 920, y: 290, width: 120, height: 50, name: "ワーカー" },
    {
      x: 40,
      y: 520,
      width: 480,
      height: 84,
      name: "クラスタ化インデックス",
      lines: ["削除マークつきのレコードを消す", "ロールバックポインタが、処理中の undo ログレコードを指すとき"],
      kind: "outside",
    },
    {
      x: 580,
      y: 520,
      width: 480,
      height: 84,
      name: "セカンダリインデックス",
      lines: ["要らなくなったレコードを消す", "今のバージョンも、要る古いバージョンも、そのレコードと等しくないとき"],
      kind: "outside",
    },
  ],
  lines: [
    { path: "M660 176 H777" },
    { path: "M840 208 V287" },
    { path: "M980 208 V287" },
    { path: "M840 340 V470", isPlain: true },
    { path: "M980 340 V470 H280 V517" },
    { path: "M700 470 V517" },
    { path: "M1040 176 H1080 V470 H980", isPlain: true },
    { path: `M${LIMIT} 110 V380`, isPlain: true, isDashed: true },
  ],
  texts: [
    { x: 40, y: 104, text: "左ほど、トランザクション番号が小さい", isStrong: true },
    { x: 718, y: 166, text: "集める", anchor: "middle" },
    { x: 910, y: 254, text: "配る", anchor: "middle" },
    { x: 1072, y: 400, text: "自分でも消す", anchor: "end" },
    { x: LIMIT, y: 400, text: "パージ用の Read View が持つ、トランザクション番号の下限 107", anchor: "middle" },
    { x: 40, y: 446, text: "パージ用の Read View は、最も古い Read View のコピー" },
    { x: 40, y: 500, text: "コーディネーターとワーカーが消すもの", isStrong: true },
    {
      x: 40,
      y: 652,
      text: "Read View が 1 つ残っていると下限が進まず、その後にコミットした変更の undo ログを読めない",
      isStrong: true,
    },
    { x: 40, y: 676, text: "削除マークを含まない undo ログでは、undo ログレコードを読まずに次の undo ログへ進む" },
  ],
};
