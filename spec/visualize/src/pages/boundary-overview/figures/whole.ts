import type { Figure, FigureBox } from "../../redo-overview/figure";

const HALF = 22;
const ASKER = { x: 40, width: 290, kind: "outside" as const };
const PART = { x: 785, width: 280 };

/** The requests from the top, each with the height that its line crosses the border at. */
const requests = [
  { y: 150, texts: ["コミットかロールバックの後に再生を指示する"] },
  { y: 200, texts: ["テーブル本体を作る・変える・消す、変更の方式を問う"] },
  { y: 250, texts: ["定義を渡して開く"] },
  { y: 300, texts: ["走査・検索し、行を読み書きする"] },
  { y: 350, texts: ["ロック読み取りで行ロックを取る"] },
  { y: 400, texts: ["開始、コミット、ロールバックを指示する"] },
  { y: 460, texts: ["行数、クラスタ化インデックスのページ数、キー値の種類数、", "範囲の行数の見積もりを読む"] },
  { y: 510, texts: ["統計を計算し直す"] },
];

/** A box as high as the requests from `first` to `last` that leave it or reach it. */
const spanning = (first: number, last: number): Pick<FigureBox, "y" | "height"> => ({
  y: requests[first].y - HALF,
  height: requests[last].y - requests[first].y + 2 * HALF,
});

/** The parts of the server on the left, what each one asks for in the middle, and what it asks on the right. */
export const wholeFigure: Figure = {
  label: "サーバーの部分ごとの、ストレージエンジンに要求するものと、要求する相手",
  boxes: [
    { x: 440, y: 12, width: 190, height: 44, name: "ステートメントの実行", opens: "statement" },
    { x: 650, y: 12, width: 160, height: 44, name: "起動とリカバリ", opens: "startup" },
    { x: 20, y: 84, width: 330, height: 506, name: "サーバー", kind: "area" },
    { ...ASKER, ...spanning(0, 1), name: "DDL の SQL コマンド" },
    { ...ASKER, ...spanning(2, 2), name: "プリペア" },
    { ...ASKER, ...spanning(3, 4), name: "エグゼキュータ" },
    { ...ASKER, ...spanning(5, 5), name: "内部セッション" },
    { ...ASKER, ...spanning(6, 6), name: "オプティマイザ" },
    { ...ASKER, ...spanning(7, 7), name: "ANALYZE TABLE の SQL コマンド" },
    { x: 770, y: 84, width: 310, height: 506, name: "ストレージエンジン", kind: "area" },
    { ...PART, ...spanning(0, 0), name: "DDL ログ" },
    { ...PART, ...spanning(1, 3), name: "開いたテーブル" },
    { ...PART, ...spanning(4, 5), name: "トランザクション" },
    { ...PART, ...spanning(6, 7), name: "統計" },
    { ...PART, y: 560 - HALF, height: 2 * HALF, name: "AUTO_INCREMENT のカウンタ" },
  ],
  lines: [...requests.map(({ y }) => ({ path: `M330 ${y} H782` })), { path: "M350 560 H782" }],
  texts: [
    { x: 360, y: 38, text: "処理の流れ" },
    ...requests.flatMap(({ y, texts }) =>
      texts.map((text, at) => ({ x: 360, y: y - 8 - (texts.length - 1 - at) * 18, text })),
    ),
    { x: 360, y: 552, text: "値の予約を要求する" },
    { x: 20, y: 618, text: "サーバーは、ストレージエンジンの操作を 2 種類に分けて呼ぶ" },
    { x: 20, y: 640, text: "テーブル 1 つ分の操作: 開く、走査、検索、行の読み書き、ロック" },
    { x: 20, y: 662, text: "ストレージエンジン全体の操作: トランザクション、DDL、起動とリカバリ" },
  ],
};
