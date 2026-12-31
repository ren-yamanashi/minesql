export type Question = { id: string; text: string };
export type Scene = { title: string; questions: Question[] };

export const scenes: readonly Scene[] = [
  {
    title: "検索",
    questions: [
      { id: "key-order", text: "キーはどう比べる？" },
      { id: "search-mode", text: "どのレコードで止まる？" },
      { id: "row-place", text: "インデックスで見つけた後、行はどこにある？" },
    ],
  },
  {
    title: "挿入",
    questions: [
      { id: "same-key", text: "同じキーがもうあるときは？" },
      { id: "no-room", text: "レコードが入らないときはどうなる？" },
      { id: "split-point", text: "ノードはどこで分ける？" },
    ],
  },
  {
    title: "削除と更新",
    questions: [
      { id: "purge", text: "削除したレコードはいつ消える？" },
      { id: "removed-by", text: "レコードを消すのはパージだけ？" },
      { id: "update-place", text: "更新したレコードはどこに書く？" },
      { id: "merge-when", text: "いつマージする？" },
      { id: "merge-where", text: "どちらの兄弟ノードへマージする？" },
    ],
  },
  {
    title: "走査",
    questions: [
      { id: "resume", text: "途中でツリーが変わったら？" },
      { id: "row-estimate", text: "区間の行数はどう見積もる？" },
    ],
  },
  { title: "並行する操作", questions: [{ id: "latch-order", text: "どのラッチをどの順に取る？" }] },
  {
    title: "ページとレコードの中身",
    questions: [
      { id: "record-links", text: "レコードはどうつながる？" },
      { id: "slot-count", text: "スロットはいつ分ける？" },
      { id: "value-bytes", text: "値はどう書く？" },
      { id: "record-max", text: "1 つのレコードは、どこまで大きくできる？" },
      { id: "old-version", text: "カラムを足す前のレコードはどう読む？" },
    ],
  },
  { title: "MySQL との違い", questions: [{ id: "unlike-mysql", text: "MySQL の B+Tree と、どこが違う？" }] },
];

export const questions: readonly Question[] = scenes.flatMap((scene) => scene.questions);

export const questionOf = (id: string | null): Question | undefined => questions.find((question) => question.id === id);
