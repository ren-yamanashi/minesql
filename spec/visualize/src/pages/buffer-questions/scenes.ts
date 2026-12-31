import type { Question, Scene } from "../questions/scenes";

export const scenes: readonly Scene[] = [
  {
    title: "大きさと設定",
    questions: [
      { id: "block-count", text: "ブロックはいくつある？" },
      { id: "config", text: "設定ファイルで変えられる値は？" },
    ],
  },
  {
    title: "同時に動くスレッド",
    questions: [
      { id: "mutex-order", text: "ミューテックスとロックはどの順に取る？" },
      { id: "flush-order", text: "フラッシュリストは LSN の順に正確に並んでいる？" },
      { id: "busy-block", text: "書き出すブロックをほかのスレッドが使っていたら？" },
      { id: "write-race", text: "書き出すと決めたブロックに、後からほかのスレッドが来たら？" },
      { id: "wait-free", text: "空きブロックを待つスレッドは何をする？" },
      { id: "same-page", text: "2 つのスレッドが同じページを同時に要求したら？" },
      { id: "evict-race", text: "見つけたブロックが、使う前に追い出されることはある？" },
    ],
  },
  {
    title: "ディスクとの読み書き",
    questions: [
      { id: "open-sync", text: "ファイルはどう開き、いつ同期する？" },
      { id: "io-completion", text: "読み書きの完了は誰が受け取る？" },
      { id: "two-inputs", text: "ページクリーナーは、なぜ 2 つの量を見て書き出す量を決める？" },
    ],
  },
  {
    title: "B+Tree から見たブロック",
    questions: [
      { id: "saved-position", text: "保存したレコードの位置は後でそのまま使える？" },
      { id: "large-scan", text: "大きな走査で読むページは、LRU リストの中で動く？" },
    ],
  },
  {
    title: "MySQL との違い",
    questions: [
      { id: "not-in-minesql", text: "MySQL にあって MineSQL が持たないものは？" },
      { id: "left-out-parts", text: "MySQL のバッファプールの部品のうち、持たないものは？" },
    ],
  },
];

export const questions: readonly Question[] = scenes.flatMap((scene) => scene.questions);

export const questionOf = (id: string | null): Question | undefined => questions.find((question) => question.id === id);
