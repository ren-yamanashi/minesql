import type { Figure } from "../../redo-overview/figure";

const [LEFT, MIDDLE, RIGHT] = [40, 410, 780];
const WIDTH = 300;
const [STAGES, STATES, WRITES] = [130, 300, 440];

/** The stages from the left to the right, over the state of the new index and what the DML writes to in the meantime. */
export const inplaceFigure: Figure = {
  label: "INPLACE でインデックスを作る 3 つの段と、その間の DML の書き先",
  boxes: [
    {
      x: LEFT,
      y: STAGES,
      width: WIDTH,
      height: 124,
      name: "準備",
      lines: [
        "排他のメタデータロックの下で行う",
        "B+Tree を作る",
        "その解放を DDL ログに記録する",
        "行ログを割り当てる",
      ],
    },
    {
      x: MIDDLE,
      y: STAGES,
      width: WIDTH,
      height: 124,
      name: "本体",
      lines: ["インデックスを構築する", "ページを書き出す", "行ログを適用する"],
    },
    {
      x: RIGHT,
      y: STAGES,
      width: WIDTH,
      height: 124,
      name: "コミット",
      lines: ["排他のメタデータロックの下で行う", "消すインデックスがあれば、", "解放を DDL ログに記録する"],
    },
    { x: MIDDLE, y: STATES, width: WIDTH, height: 60, name: "作成中", lines: ["DML は行ログに書く"], kind: "full" },
    { x: RIGHT, y: STATES, width: WIDTH, height: 60, name: "完了", lines: ["DML は B+Tree に書く"], kind: "full" },
    { x: LEFT, y: WRITES, width: 210, height: 84, name: "DML のトランザクション", kind: "outside" },
    {
      x: MIDDLE,
      y: WRITES,
      width: WIDTH,
      height: 84,
      name: "行ログ",
      lines: ["メモリのブロック", "溢れた分の一時ファイル"],
    },
    { x: RIGHT, y: WRITES, width: WIDTH, height: 84, name: "作る B+Tree", lines: ["新しいインデックス"] },
    { x: LEFT, y: 650, width: WIDTH, height: 60, name: "テーブルを作り直す INPLACE", opens: "rebuild" },
  ],
  lines: [
    { path: `M340 ${STAGES + 52} H${MIDDLE - 3}` },
    { path: `M710 ${STAGES + 52} H${RIGHT - 3}` },
    { path: `M250 ${WRITES + 42} H${MIDDLE - 3}` },
    { path: `M710 ${WRITES + 42} H${RIGHT - 3}` },
    { path: `M145 ${WRITES + 84} V590 H930 V${WRITES + 87}` },
  ],
  texts: [
    { x: LEFT, y: 112, text: "色の付いた箱: インデックスの作成の状態" },
    { x: LEFT, y: STATES + 25, text: "作るインデックスの作成の状態", isStrong: true },
    { x: LEFT, y: STATES + 49, text: "DML は、書く前にこの状態を見る" },
    { x: RIGHT, y: STATES + 84, text: "コミットの段の間、DML は止まる" },
    { x: 330, y: WRITES + 33, text: "作成中の変更", anchor: "middle" },
    { x: 745, y: WRITES + 33, text: "適用", anchor: "middle" },
    { x: 165, y: 581, text: "完了になった後の変更" },
    { x: MIDDLE, y: WRITES + 108, text: "一時ファイルが上限に達すると、DDL は失敗する" },
    {
      x: MIDDLE,
      y: WRITES + 132,
      text: "作るインデックスが UNIQUE なら、一意のキーが重なったときも、DDL は失敗する",
    },
    { x: LEFT, y: 624, text: "元のテーブルの行は、構築の間も、元のクラスタ化インデックスで読み書きする" },
    { x: 360, y: 672, text: "主キーを変えるときなどは、テーブルを別の名前で作り直してから入れ替える" },
    { x: 360, y: 698, text: "行ログには、作るインデックスではなく、行への変更を書く" },
  ],
};
