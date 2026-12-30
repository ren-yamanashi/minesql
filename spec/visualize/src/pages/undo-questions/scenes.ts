import type { Question, Scene } from "../questions/scenes";

export const scenes: readonly Scene[] = [
  {
    title: "コミットの後",
    questions: [{ id: "kept-log", text: "コミットした後の undo ログは、次のトランザクションが使う？" }],
  },
  {
    title: "ロールバック",
    questions: [{ id: "secondary-rollback", text: "ロールバックは、セカンダリインデックスのレコードを消す？" }],
  },
];

export const questions: readonly Question[] = scenes.flatMap((scene) => scene.questions);

export const questionOf = (id: string | null): Question | undefined => questions.find((question) => question.id === id);
