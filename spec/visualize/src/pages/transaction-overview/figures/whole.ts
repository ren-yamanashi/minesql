import type { Figure, FigureBox, FigureLine, FigureText } from "../../redo-overview/figure";

const states: FigureBox[] = [
  { x: 20, y: 18, width: 1080, height: 410, name: "トランザクション", kind: "area" },
  { x: 36, y: 192, width: 100, height: 72, name: "未開始", lines: ["ID は 0"] },
  { x: 380, y: 108, width: 330, height: 262, name: "進行中", kind: "area" },
  { x: 400, y: 146, width: 290, height: 52, name: "読み取り専用", lines: ["ID は 0"] },
  { x: 400, y: 298, width: 290, height: 52, name: "読み書き", lines: ["ID を持つ"] },
  { x: 940, y: 146, width: 130, height: 52, name: "コミット済み" },
];

const transitions: FigureBox[] = [
  { x: 434, y: 202, width: 176, height: 24, name: "読み書きへの切り替え", kind: "label", opens: "start" },
  { x: 770, y: 142, width: 100, height: 24, name: "コミット", kind: "label", opens: "commit" },
  { x: 756, y: 232, width: 128, height: 24, name: "ロールバック", kind: "label", opens: "rollback" },
];

const transitionLines: FigureLine[] = [
  { path: "M136 212 H160 V172 H397" },
  { path: "M136 244 H160 V324 H397" },
  { path: "M424 198 V295" },
  { path: "M710 172 H937" },
  { path: "M710 262 H1005 V201" },
  { path: "M1005 146 V54 H72 V189" },
  { path: "M600 146 V92 H104 V189" },
  { path: "M630 370 V404 H680 V373" },
];

const transitionTexts: FigureText[] = [
  { x: 172, y: 164, text: "最初の操作が読み取り" },
  { x: 172, y: 316, text: "最初の操作が挿入" },
  { x: 172, y: 344, text: "ID を払い出し、一覧に入れる" },
  { x: 438, y: 242, text: "排他の行ロックを取る前か、" },
  { x: 438, y: 260, text: "挿入・更新・削除を始めるときに、" },
  { x: 438, y: 278, text: "ID を払い出し、一覧に入れる" },
  { x: 722, y: 284, text: "undo ログで全体を戻した後は、" },
  { x: 722, y: 302, text: "コミットと同じ手順" },
  { x: 330, y: 46, text: "行ロックを解放し、ID を 0 にして使い直す" },
  { x: 172, y: 84, text: "autocommit のロックを取らない読み取りは、Read View を閉じて、直接戻る" },
  { x: 692, y: 392, text: "ステートメントのロールバック", isStrong: true },
  { x: 692, y: 412, text: "セーブポイントまで戻し、行ロックは解放しない" },
];

/** What the transitions use, joined by dashed lines, since a solid line is a transition. */
const used: FigureBox[] = [
  { x: 20, y: 484, width: 200, height: 56, name: "ID のカウンタ", opens: "counter" },
  {
    x: 280,
    y: 484,
    width: 320,
    height: 56,
    name: "進行中の読み書きのトランザクションの一覧",
    lines: ["コミットで外れる"],
    opens: "list",
  },
  {
    x: 632,
    y: 484,
    width: 180,
    height: 56,
    name: "セーブポイント",
    lines: ["ステートメントの開始時点"],
    opens: "savepoint",
  },
  { x: 900, y: 484, width: 200, height: 56, name: "内部セッション", kind: "outside" },
  { x: 20, y: 600, width: 250, height: 56, name: "トランザクションシステムのページ", kind: "outside" },
  { x: 350, y: 600, width: 180, height: 56, name: "Read View", lines: ["コミットで閉じる"], kind: "outside" },
  {
    x: 570,
    y: 566,
    width: 530,
    height: 106,
    lines: ["書き込んだトランザクションが終わるときに、左から順に使う"],
    kind: "area",
  },
  { x: 586, y: 602, width: 156, height: 56, name: "undo ログ", lines: ["コミットを記録する"], kind: "outside" },
  { x: 757, y: 602, width: 156, height: 56, name: "ロック", lines: ["行ロックを解放する"], kind: "outside" },
  { x: 928, y: 602, width: 156, height: 56, name: "redo ログ", lines: ["同期する"], kind: "outside" },
];

const usedLines = [
  "M420 350 V446 H120 V481",
  "M456 350 V481",
  "M655 404 V481",
  "M120 540 V597",
  "M440 540 V597",
  "M916 484 V431",
  "M856 428 V563",
].map((path): FigureLine => ({ path, isDashed: true }));

const usedTexts: FigureText[] = [
  { x: 132, y: 472, text: "ID を取る" },
  { x: 468, y: 472, text: "読み書きになると入る" },
  { x: 667, y: 472, text: "戻す先" },
  { x: 132, y: 562, text: "256 ごとに書く" },
  { x: 452, y: 562, text: "作るときにコピーする" },
  { x: 928, y: 450, text: "コミットと" },
  { x: 928, y: 468, text: "ロールバックを指示する" },
];

/** The states of one transaction as boxes and what moves it as solid lines, over what the transitions use. */
export const wholeFigure: Figure = {
  label: "トランザクションの状態と、状態を移すきっかけ",
  boxes: [...states, ...transitions, ...used],
  lines: [...transitionLines, ...usedLines],
  texts: [...transitionTexts, ...usedTexts],
};
