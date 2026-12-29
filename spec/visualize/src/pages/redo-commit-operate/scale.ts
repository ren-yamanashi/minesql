import type { MtrKind } from "./log";

/** The transactions that the reader operates, each of which changes a page of its own. */
export const TRANSACTIONS = [1, 2, 3] as const;
export type TransactionId = (typeof TRANSACTIONS)[number];

/** The bytes of data before the first LSN, which 16 blocks hold. */
export const FIRST_DATA = 16 * 496;
/** The bytes of data that each kind of mini-transaction writes. */
export const BYTES: Record<MtrKind, number> = { change: 160, commit: 96 };
/** The wait events of the synchronization. */
export const EVENTS = 2048;

/** What this page leaves out or fixes, against the specification. */
export const scaled: { name: string; real: string; here: string }[] = [
  {
    name: "1 つの mini-transaction が書くバイト数",
    real: "変更の中身で決まる",
    here: `ページの変更は ${BYTES.change} バイト、コミットは ${BYTES.commit} バイト`,
  },
  {
    name: "データページを変更する前の、undo ログの mini-transaction",
    real: "データページの mini-transaction より先にコミットする",
    here: "省く",
  },
  {
    name: "書き込みのスレッドと同期のスレッド",
    real: "バックグラウンドで動き続ける",
    here: "ボタンを押したときだけ進む",
  },
  {
    name: "待ちのイベントで眠ったスレッド",
    real: "起こされなくても、時間がたつと同期が済んだ LSN を確かめ直す",
    here: "起こされたときだけ確かめ直す",
  },
  {
    name: "ページの書き出しとチェックポイント",
    real: "書き出したページは、フラッシュリストから外れる",
    here: "省く。ダーティーページはフラッシュリストに残り続ける。書き出しとチェックポイントは「シミュレーション (チェックポイント)」で見られる",
  },
  {
    name: "変更を始める前の、redo ログファイルの空きの確認",
    real: "空きが足りなければ、変更を始める前に待つ",
    here: "省く。空きは足りているものとして扱う",
  },
];
