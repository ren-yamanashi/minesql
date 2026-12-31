import type { Figure } from "../../redo-overview/figure";

const DONE = { x: 800, width: 280 };

/** What the server instructs at a startup, from the top, with what the storage engine does for it. */
export const startupFigure: Figure = {
  label: "起動のときに、サーバーがストレージエンジンに指示する順序",
  boxes: [
    { x: 40, y: 150, width: 260, height: 400, name: "サーバー", kind: "outside" },
    { x: 40, y: 590, width: 260, height: 50, lines: ["ステートメントを受け付ける"], kind: "outside" },
    { x: 780, y: 130, width: 320, height: 440, name: "ストレージエンジン", kind: "area" },
    {
      ...DONE,
      y: 174,
      height: 72,
      lines: ["クラッシュリカバリを行う", "(redo ログの適用、未完了の", "トランザクションの一覧の復元)"],
    },
    { ...DONE, y: 392, height: 56, lines: ["ディクショナリを変更していた", "トランザクションを戻す"] },
    {
      ...DONE,
      y: 474,
      height: 72,
      lines: ["DDL ログを再生する", "残りの未完了のトランザクションを、", "バックグラウンドスレッドで戻し始める"],
    },
  ],
  lines: [
    { path: "M300 210 H797" },
    { path: "M780 280 H303", isDashed: true },
    { path: "M300 350 H777" },
    { path: "M300 420 H797" },
    { path: "M300 510 H797" },
    { path: "M170 550 V587" },
  ],
  texts: [
    {
      x: 40,
      y: 118,
      text: "サーバーは、起動、ディクショナリのリカバリ、リカバリ後の処理を、この順でストレージエンジンに指示する",
      isStrong: true,
    },
    { x: 330, y: 202, text: "起動する" },
    { x: 330, y: 272, text: "ディクショナリテーブルを開ける状態で戻る" },
    { x: 330, y: 342, text: "ディクショナリテーブルを作る (初回) または開く" },
    { x: 330, y: 412, text: "ディクショナリのリカバリを指示する" },
    { x: 330, y: 502, text: "リカバリ後の処理を指示する" },
    { x: 182, y: 574, text: "リカバリ後の処理が終わってから" },
    { x: 40, y: 690, text: "ストレージエンジンは、redo ログの適用を自身の起動の中で行う" },
    {
      x: 40,
      y: 714,
      text: "ディクショナリを変更していたトランザクションを DDL ログの再生の前に戻すのは、ディクショナリテーブルにロックを残さないため",
    },
    {
      x: 40,
      y: 738,
      text: "残りの未完了のトランザクションはバックグラウンドスレッドで戻し、サーバーのステートメントの受け付けを待たせない",
    },
  ],
};
