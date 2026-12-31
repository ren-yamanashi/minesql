import type { Question, Scene } from "../questions/scenes";

export const scenes: readonly Scene[] = [
  {
    title: "始まり",
    questions: [
      { id: "begin", text: "BEGIN の時点で、トランザクションは始まる？" },
      { id: "locking-read", text: "ロックを取る SELECT で、トランザクション ID を得る？" },
    ],
  },
  { title: "終わり", questions: [{ id: "disconnect", text: "接続が切れたら、変更はどうなる？" }] },
  {
    title: "起動",
    questions: [{ id: "startup-margin", text: "起動時に、ID のカウンタに 2 × 256 を足すのはなぜ？" }],
  },
  {
    title: "MySQL との違い",
    questions: [{ id: "unlike-mysql", text: "MySQL のトランザクションと、どこが違う？" }],
  },
];

export const questions: readonly Question[] = scenes.flatMap((scene) => scene.questions);

export const questionOf = (id: string | null): Question | undefined => questions.find((question) => question.id === id);
