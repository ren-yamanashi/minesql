import type { Figure } from "../../redo-overview/figure";

const ASKER = { x: 60, width: 240, kind: "outside" as const };
const DONE = { x: 800, width: 280, height: 56 };

/** The requests of a statement from the top, each with what the storage engine does for it. */
const requests = [
  {
    y: 250,
    text: "未使用の開いたテーブルを取ったときは、状態のリセットを要求する",
    done: ["開いたテーブルを、取ったセッションの", "トランザクションに結びつけ直す"],
  },
  {
    y: 320,
    text: "なければ、定義を渡して、テーブルを開く操作を要求する",
    done: ["定義から内部形式を組み立て、", "開いたテーブルを返す"],
  },
  {
    y: 390,
    text: "ステートメントの始まりを知らせる",
    done: ["始まりと終わりの間の操作を、", "1 つのトランザクションに結びつける"],
  },
  {
    y: 460,
    text: "開いたテーブルを走査・検索し、行を読み書きする",
    done: ["行 (行形式) を返す", "読み書きの中で起きたエラーも返す"],
  },
  {
    y: 530,
    text: "ステートメントの終わりを知らせる",
    done: ["トランザクションの外なら、", "ここでコミットする"],
  },
  {
    y: 600,
    text: "開いたテーブルのリセットを要求する",
    done: ["渡されたインデックス条件と", "レコードバッファを捨てる"],
  },
];

/** What crosses the border in a statement, from the top, with the part of the server that asks on the left. */
export const statementFigure: Figure = {
  label: "1 つのステートメントで、サーバーがストレージエンジンに要求する順序",
  boxes: [
    { x: 40, y: 140, width: 280, height: 550, name: "サーバー", kind: "area" },
    { ...ASKER, y: 174, height: 168, name: "プリペア" },
    { ...ASKER, y: 368, height: 44, name: "内部セッション" },
    { ...ASKER, y: 438, height: 44, name: "エグゼキュータ" },
    { ...ASKER, y: 508, height: 168, name: "内部セッション" },
    { x: 780, y: 140, width: 320, height: 550, name: "ストレージエンジン", kind: "area" },
    ...requests.map(({ y, done }) => ({ ...DONE, y: y - DONE.height / 2, lines: done })),
  ],
  lines: requests.map(({ y }) => ({ path: `M300 ${y} H797` })),
  texts: [
    {
      x: 40,
      y: 118,
      text: "サーバーはステートメントの始まりと終わりを知らせ、ストレージエンジンはその間の操作を 1 つのトランザクションに結びつける",
      isStrong: true,
    },
    { x: 330, y: 200, text: "テーブルキャッシュに、未使用の開いたテーブルがあるかを見る" },
    ...requests.map(({ y, text }) => ({ x: 330, y: y - 8, text })),
    { x: 330, y: 660, text: "開いたテーブルをテーブルキャッシュに返す" },
    { x: 40, y: 716, text: "サーバーが閉じる操作を要求するのは、開いたテーブルをテーブルキャッシュから捨てるとき" },
    {
      x: 40,
      y: 740,
      text: "閉じる操作では、ストレージエンジンは開いたテーブルを解放し、定義から組み立てた内部形式は保持して、次に開くときに使う",
    },
  ],
};
