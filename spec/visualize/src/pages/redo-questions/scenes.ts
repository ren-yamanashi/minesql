import type { Question, Scene } from "../questions/scenes";

export const scenes: readonly Scene[] = [
  {
    title: "ページを書く",
    questions: [
      { id: "write-page", text: "ダーティーページは、いつでもディスクに書ける？" },
      { id: "flush-list-order", text: "フラッシュリストに、変更の順と違う順で入れてよい？" },
      { id: "log-mode", text: "ページの変更は、いつも redo ログに書く？" },
    ],
  },
  {
    title: "redo ログを書く",
    questions: [
      { id: "commit-record", text: "コミットしたことは、redo ログに書かれる？" },
      { id: "spin-limit", text: "コミットするスレッドは、眠る前にどれだけスピンする？" },
      { id: "write-padding", text: "書く分より広く、0 で埋めて書くのはいつ？" },
    ],
  },
  {
    title: "MySQL との違い",
    questions: [{ id: "unlike-mysql", text: "MySQL の redo ログと、どこが違う？" }],
  },
];

export const questions: readonly Question[] = scenes.flatMap((scene) => scene.questions);

export const questionOf = (id: string | null): Question | undefined => questions.find((question) => question.id === id);
