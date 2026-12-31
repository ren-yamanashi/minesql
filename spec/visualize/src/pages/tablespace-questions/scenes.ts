import type { Question, Scene } from "../questions/scenes";

export const scenes: readonly Scene[] = [
  {
    title: "ファイルの大きさ",
    questions: [
      { id: "small-table", text: "小さなテーブルのファイルは、どれくらいの大きさ？" },
      { id: "undo-growth", text: "undo テーブルスペースを続けて伸ばすと、1 回に伸ばす幅はどうなる？" },
      { id: "full-disk", text: "ディスクに空きが無いとき、レコードの削除は進められる？" },
    ],
  },
  {
    title: "ページの破損",
    questions: [{ id: "torn-page", text: "書き込みが途中で止まったページを、どう見分ける？" }],
  },
  {
    title: "MySQL との違い",
    questions: [
      { id: "unlike-mysql", text: "MySQL のテーブルスペースと、どこが違う？" },
      { id: "left-out", text: "MySQL にあって、MineSQL のテーブルスペースに無いものは？" },
    ],
  },
];

export const questions: readonly Question[] = scenes.flatMap((scene) => scene.questions);

export const questionOf = (id: string | null): Question | undefined => questions.find((question) => question.id === id);
