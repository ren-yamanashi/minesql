import type { Figure } from "../figure";

const STORE = { x: 40, width: 200 };
const THREAD = { x: 350, width: 220, height: 60 };
const NOTIFIER = { x: 640, width: 220, height: 60 };

/** The six threads, between what they read and what they write or wake. */
export const threadsFigure: Figure = {
  label: "6 本のバックグラウンドスレッドの受け持ち",
  boxes: [
    { ...STORE, y: 120, height: 70, name: "ログバッファ" },
    { ...STORE, y: 290, height: 70, name: "OS のバッファ", kind: "outside" },
    { ...STORE, y: 460, height: 270, name: "redo ログファイル" },
    { ...THREAD, y: 205, name: "書き込みのスレッド" },
    { ...THREAD, y: 375, name: "同期のスレッド" },
    { ...NOTIFIER, y: 205, name: "書き込みの通知のスレッド" },
    { ...NOTIFIER, y: 375, name: "同期の通知のスレッド" },
    { x: 930, y: 205, width: 170, height: 280, name: "待つスレッド", kind: "outside" },
    { ...THREAD, y: 545, name: "チェックポイントのスレッド" },
    { ...THREAD, y: 650, name: "ファイルの管理のスレッド" },
    { x: 860, y: 545, width: 240, height: 60, name: "フラッシュリスト", kind: "outside" },
  ],
  lines: [
    { path: "M240 155 H460 V202" },
    { path: "M460 265 V310 H243" },
    { path: "M240 340 H460 V372" },
    { path: "M460 435 V490 H243" },
    { path: "M570 235 H637" },
    { path: "M860 235 H927" },
    { path: "M570 405 H637" },
    { path: "M860 405 H927" },
    { path: "M520 265 V300 H927" },
    { path: "M520 435 V470 H927" },
    { path: "M860 575 H573" },
    { path: "M350 575 H243" },
    { path: "M350 680 H243" },
    { path: "M460 605 V647" },
  ],
  texts: [
    { x: 295, y: 146, text: "読む", anchor: "middle" },
    { x: 295, y: 302, text: "書き込む", anchor: "middle" },
    { x: 295, y: 482, text: "同期する", anchor: "middle" },
    { x: 893, y: 226, text: "起こす", anchor: "middle" },
    { x: 893, y: 396, text: "起こす", anchor: "middle" },
    { x: 532, y: 292, text: "LSN の進みが 1 つの待ちのイベントに収まれば自分で起こす" },
    { x: 532, y: 462, text: "LSN の進みが 1 つの待ちのイベントに収まれば自分で起こす" },
    { x: 715, y: 566, text: "末尾のブロックの最初の変更の LSN を読む", anchor: "middle" },
    { x: 295, y: 566, text: "LSN を書く", anchor: "middle" },
    { x: 295, y: 671, text: "作る、使い直す", anchor: "middle" },
    { x: 470, y: 631, text: "チェックポイントが次のファイルへ進むと起こす" },
  ],
};
