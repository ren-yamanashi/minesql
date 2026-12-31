import type { Question, Scene } from "../questions/scenes";

export const scenes: readonly Scene[] = [
  {
    title: "待つかどうか",
    questions: [
      { id: "insert-intention", text: "同じギャップへの挿入どうしは待つ？" },
      { id: "overtake", text: "待っているロックを追い越せる？" },
      { id: "resume-after-wait", text: "ロックを待った後、走査はどこから続ける？" },
    ],
  },
  {
    title: "どのロックを取るか",
    questions: [
      { id: "unmatched-row", text: "READ COMMITTED で、WHERE に合わない行のロックは残る？" },
      { id: "implicit-secondary", text: "セカンダリインデックスでは、暗黙のロックをどう見つける？" },
      { id: "foreign-key", text: "外部キーの検査は、どのロックを取る？" },
    ],
  },
  {
    title: "テーブルのロック",
    questions: [
      { id: "intention-lock", text: "MineSQL が意図ロックを持たなくてよいのはなぜ？" },
      { id: "auto-increment", text: "1 つの INSERT の AUTO_INCREMENT の値が、続き番号にならないのはなぜ？" },
    ],
  },
  {
    title: "MySQL との違い",
    questions: [{ id: "unlike-mysql", text: "MySQL の行ロックと、どこが違う？" }],
  },
];

export const questions: readonly Question[] = scenes.flatMap((scene) => scene.questions);

export const questionOf = (id: string | null): Question | undefined => questions.find((question) => question.id === id);
