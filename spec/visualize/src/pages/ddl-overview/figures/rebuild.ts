import type { Figure } from "../../redo-overview/figure";

const [LEFT, MIDDLE, RIGHT] = [40, 410, 780];
const WIDTH = 300;
const STAGES = 130;

/** The stages from the left to the right, over the two tables and the row log that leads from one to the other. */
export const rebuildFigure: Figure = {
  label: "テーブルを作り直す INPLACE で、行と DML の変更が新しいテーブルに入る道筋",
  boxes: [
    {
      x: LEFT,
      y: STAGES,
      width: WIDTH,
      height: 104,
      name: "準備",
      lines: ["新しいファイルの削除を DDL ログに記録する", "新しいテーブルを別の名前で作る", "行ログを割り当てる"],
    },
    {
      x: MIDDLE,
      y: STAGES,
      width: WIDTH,
      height: 104,
      name: "本体",
      lines: ["行を新しいテーブルに入れる", "行ログを適用する"],
    },
    {
      x: RIGHT,
      y: STAGES,
      width: WIDTH,
      height: 104,
      name: "コミット",
      lines: ["残りの行ログを適用する", "新旧のテーブルの名前を入れ替える", "古いテーブルを削除する"],
    },
    { x: LEFT, y: 400, width: 210, height: 60, name: "DML のトランザクション", kind: "outside" },
    { x: MIDDLE, y: 310, width: WIDTH, height: 60, name: "行ログ", lines: ["行の挿入・更新・削除の記録"] },
    { x: MIDDLE, y: 490, width: WIDTH, height: 60, name: "元のテーブル", lines: ["入れ替えるまで読み書きする"] },
    { x: RIGHT, y: 400, width: WIDTH, height: 60, name: "新しいテーブル", lines: ["準備の段で、別の名前で作る"] },
  ],
  lines: [
    { path: `M340 ${STAGES + 52} H${MIDDLE - 3}` },
    { path: `M710 ${STAGES + 52} H${RIGHT - 3}` },
    { path: "M145 400 V340 H407" },
    { path: "M145 460 V520 H407" },
    { path: "M710 340 H930 V397" },
    { path: "M710 520 H930 V463" },
  ],
  texts: [
    { x: 160, y: 331, text: "同じ変更を、行ログにも書く" },
    { x: 160, y: 511, text: "いつもどおり、行を変える" },
    { x: 724, y: 331, text: "本体の段で適用する" },
    { x: 724, y: 511, text: "走査した行を一括ロードする" },
    {
      x: LEFT,
      y: 610,
      text: "行ログには、ロールバックで戻した変更も書く",
    },
    {
      x: LEFT,
      y: 640,
      text: "本体の段で適用した後に書かれた行ログの残りは、排他のメタデータロックで DML を止めたコミットの段で適用する",
    },
    {
      x: LEFT,
      y: 670,
      text: "名前の入れ替えと古いテーブルの削除も、DDL ログに記録する。コミットの前に失敗すれば、元のテーブルが元の名前で残る",
    },
  ],
};
