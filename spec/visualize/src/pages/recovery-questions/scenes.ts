import type { Question, Scene } from "../questions/scenes";

export const scenes: readonly Scene[] = [
  {
    title: "起動の設定",
    questions: [
      { id: "force-level", text: "データファイルが破損して起動できないとき、何を省いて起動できる？" },
      { id: "read-only", text: "読み取り専用で起動すると、何が変わる？" },
    ],
  },
  {
    title: "redo ログを読む",
    questions: [
      { id: "checkpoint-field", text: "チェックポイントの欄の書き込みが途中で止まったら、どうなる？" },
      { id: "redo-end", text: "redo ログの終わりは、どう分かる？" },
      { id: "hash-limit", text: "集めた redo ログレコードが、メモリに入りきらないときはどうなる？" },
    ],
  },
  {
    title: "テーブルスペースのファイル",
    questions: [
      { id: "file-operations", text: "ファイルの操作の redo ログレコードは、いつ処理する？" },
      { id: "missing-tablespace", text: "redo ログにあるテーブルスペースのファイルが、見つからないときはどうなる？" },
    ],
  },
  {
    title: "AUTO_INCREMENT",
    questions: [{ id: "auto-increment", text: "クラッシュの後、AUTO_INCREMENT は続きから振られる？" }],
  },
  {
    title: "MySQL との違い",
    questions: [{ id: "unlike-mysql", text: "MySQL のクラッシュリカバリと、どこが違う？" }],
  },
];

export const questions: readonly Question[] = scenes.flatMap((scene) => scene.questions);

export const questionOf = (id: string | null): Question | undefined => questions.find((question) => question.id === id);
