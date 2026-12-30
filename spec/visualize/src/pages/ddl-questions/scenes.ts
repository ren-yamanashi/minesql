import type { Question, Scene } from "../questions/scenes";

export const scenes: readonly Scene[] = [
  {
    title: "ALTER TABLE の方式",
    questions: [
      { id: "alter-method", text: "この ALTER TABLE は、どの方式になる？" },
      { id: "add-column-rebuild", text: "ADD COLUMN なのに、テーブルを作り直すのはいつ？" },
      { id: "varchar-length", text: "VARCHAR の長さを変えるだけで、行をコピーするのはいつ？" },
    ],
  },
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
];

export const questions: readonly Question[] = scenes.flatMap((scene) => scene.questions);

export const questionOf = (id: string | null): Question | undefined => questions.find((question) => question.id === id);
