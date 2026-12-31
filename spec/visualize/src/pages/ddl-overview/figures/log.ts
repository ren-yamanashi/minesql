import type { Figure } from "../../redo-overview/figure";

const [UNDO, REDO] = [150, 410];
const [WRITER, END] = [360, 790];

/** The two ways of writing a record, one above the other, each with what a commit and a rollback leave of it. */
export const logFigure: Figure = {
  label: "DDL ログの記録の 2 通りの書き方と、DDL が終わった後に残る記録",
  boxes: [
    {
      x: 40,
      y: UNDO + 40,
      width: 260,
      height: 84,
      name: "ロールバックしたら取り消す操作",
      lines: ["テーブルを作る", "名前を変える"],
    },
    {
      x: WRITER,
      y: UNDO,
      width: 330,
      height: 64,
      name: "別のトランザクション",
      lines: ["記録を挿入し、すぐにコミットする"],
    },
    { x: WRITER, y: UNDO + 100, width: 330, height: 64, name: "DDL のトランザクション", lines: ["その記録を消す"] },
    { x: END, y: UNDO, width: 290, height: 64, name: "コミットした後", lines: ["記録は消えている"], kind: "free" },
    {
      x: END,
      y: UNDO + 100,
      width: 290,
      height: 64,
      name: "ロールバックした後",
      lines: ["記録が残り、再生で取り消す"],
      kind: "full",
    },
    {
      x: 40,
      y: REDO + 40,
      width: 260,
      height: 84,
      name: "コミットしたら行う操作",
      lines: ["テーブルを消す", "インデックスを消す"],
    },
    { x: WRITER, y: REDO + 50, width: 330, height: 64, name: "DDL のトランザクション", lines: ["記録を挿入する"] },
    {
      x: END,
      y: REDO,
      width: 290,
      height: 64,
      name: "コミットした後",
      lines: ["記録が残り、再生で行う"],
      kind: "full",
    },
    {
      x: END,
      y: REDO + 100,
      width: 290,
      height: 64,
      name: "ロールバックした後",
      lines: ["記録は、挿入ごと戻っている"],
      kind: "free",
    },
  ],
  lines: [
    { path: `M300 ${UNDO + 60} H330 V${UNDO + 32} H${WRITER - 3}` },
    { path: `M${WRITER + 165} ${UNDO + 64} V${UNDO + 97}` },
    { path: `M690 ${UNDO + 132} H740 V${UNDO + 32} H${END - 3}` },
    { path: `M740 ${UNDO + 132} H${END - 3}` },
    { path: `M300 ${REDO + 82} H${WRITER - 3}` },
    { path: `M690 ${REDO + 82} H740 V${REDO + 32} H${END - 3}` },
    { path: `M740 ${REDO + 82} V${REDO + 132} H${END - 3}` },
  ],
  texts: [
    { x: 40, y: 124, text: "色の付いた箱: 記録が残っている" },
    { x: WRITER, y: 124, text: "DDL の途中の書き込み", isStrong: true },
    { x: END, y: 124, text: "DDL ログに残るもの", isStrong: true },
    {
      x: 40,
      y: UNDO + 200,
      text: "記録の種類: B+Tree の解放、ファイルの削除、ファイルの名前の変更、内部形式の名前の変更、内部形式の破棄",
    },
    {
      x: 40,
      y: UNDO + 222,
      text: "内部形式: ストレージエンジンが、テーブルの定義から組み立てて保持するもの (レコード形式、キーの比較の仕方)",
    },
    { x: 40, y: REDO + 200, text: "記録の種類: B+Tree の解放、ファイルの削除、動的メタデータの控えの削除" },
    {
      x: 40,
      y: 660,
      text: "再生は、記録の ID の大きい順に行う。後の操作から先に戻すためである",
      isStrong: true,
    },
    { x: 40, y: 686, text: "1 件再生するたびに、別のトランザクションでその記録を消してコミットする" },
    {
      x: 40,
      y: 712,
      text: "起動時は、データディクショナリの DDL のトランザクションを戻してから、残っているすべての記録を再生する",
    },
  ],
};
