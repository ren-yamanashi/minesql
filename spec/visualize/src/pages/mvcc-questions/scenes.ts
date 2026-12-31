import type { Question, Scene } from "../questions/scenes";

export const scenes: readonly Scene[] = [
  {
    title: "Read View",
    questions: [{ id: "snapshot-start", text: "START TRANSACTION WITH CONSISTENT SNAPSHOT は、BEGIN と何が違う？" }],
  },
  {
    title: "セカンダリインデックス",
    questions: [
      { id: "secondary-read", text: "セカンダリインデックスから読む行が見えるかを、どう決める？" },
      { id: "secondary-purge", text: "パージは、セカンダリインデックスのレコードをいつ消せる？" },
    ],
  },
  {
    title: "パージのスレッド",
    questions: [{ id: "purge-threads", text: "パージは、何本のスレッドで動く？" }],
  },
];

export const questions: readonly Question[] = scenes.flatMap((scene) => scene.questions);

export const questionOf = (id: string | null): Question | undefined => questions.find((question) => question.id === id);
