import type { Question, Scene } from "../questions/scenes";

export const scenes: readonly Scene[] = [
  {
    title: "INPLACE の間の DML と読み取り",
    questions: [
      { id: "rebuild-writes", text: "テーブルを作り直す間の変更は、どこに書く？" },
      { id: "new-index-visibility", text: "作ったばかりのインデックスを、前から続くトランザクションは使える？" },
    ],
  },
  {
    title: "一括ロード",
    questions: [
      { id: "bulk-load-crash", text: "一括ロードはページの中身を redo ログに書かないのに、クラッシュで失われない？" },
      { id: "fill-page", text: "一括ロードは、ページをどこまで埋める？" },
    ],
  },
  {
    title: "MySQL との違い",
    questions: [{ id: "unlike-mysql", text: "MySQL の DDL と、どこが違う？" }],
  },
];

export const questions: readonly Question[] = scenes.flatMap((scene) => scene.questions);

export const questionOf = (id: string | null): Question | undefined => questions.find((question) => question.id === id);
