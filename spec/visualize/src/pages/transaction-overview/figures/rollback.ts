import type { Figure } from "../../redo-overview/figure";

const HEIGHT = 50;
const yOf = (at: number): number => 122 + at * 62;

const rows = [
  { name: "戻す範囲", whole: ["番号 0 の undo ログレコードまで"], statement: ["セーブポイントの番号まで"] },
  { name: "行ロック", whole: ["すべて解放する"], statement: ["解放しない"] },
  { name: "一覧", whole: ["外れる"], statement: ["残る"] },
  { name: "redo ログの同期", whole: ["同期する"], statement: ["同期しない"] },
  { name: "状態", whole: ["同期の後に、未開始に戻る"], statement: ["進行中のまま"] },
];

const ERROR = { y: 548, width: 200, height: 74 };
const errors = [
  ["デッドロック", "トランザクション全体"],
  ["ロック待ちのタイムアウト", "既定ではステートメントだけ"],
  ["重複キーの違反", "ステートメントだけ"],
  ["外部キーの違反", "ステートメントだけ"],
  ["使えないインデックス", "ステートメントだけ"],
];

/** The two rollbacks side by side, and which of them each error causes. */
export const rollbackFigure: Figure = {
  label: "トランザクション全体のロールバックと、ステートメントだけのロールバックの違い",
  boxes: [
    ...rows.flatMap(({ whole, statement }, at) => [
      { x: 200, y: yOf(at), width: 420, height: HEIGHT, lines: whole },
      { x: 660, y: yOf(at), width: 420, height: HEIGHT, lines: statement },
    ]),
    ...errors.map((lines, at) => ({ ...ERROR, x: 40 + at * 210, lines })),
  ],
  lines: [],
  texts: [
    { x: 410, y: 102, text: "トランザクション全体を戻す", anchor: "middle", isStrong: true },
    { x: 870, y: 102, text: "ステートメントだけを戻す", anchor: "middle", isStrong: true },
    ...rows.map(({ name }, at) => ({ x: 40, y: yOf(at) + 30, text: name })),
    { x: 40, y: 450, text: "全体のロールバックは、変更を戻した後に、コミットと同じ手順で終える" },
    {
      x: 40,
      y: 474,
      text: "ステートメントだけを戻すときは、戻すレコードの暗黙のロックを、戻す前に通常の行ロックに変える (REPEATABLE READ)",
    },
    { x: 40, y: 528, text: "エラーと、戻す範囲", isStrong: true },
    { x: 40, y: 652, text: "ロック待ちのタイムアウトで全体を戻すかは、サーバーの設定ファイルの値で決まる" },
    { x: 40, y: 676, text: "BEGIN の外では、ステートメントのロールバックが、トランザクション全体のロールバックになる" },
    { x: 40, y: 700, text: "接続が切れると、進行中のトランザクションを全体で戻す" },
  ],
};
