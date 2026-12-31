import { settings } from "../redo-questions/spin/limit";
import type { MtrKind } from "./log";

/** The transactions that the reader operates, each of which changes a page of its own. */
export const TRANSACTIONS = [1, 2, 3] as const;
export type TransactionId = (typeof TRANSACTIONS)[number];

/** The bytes of data before the first LSN, which 16 blocks hold. */
export const FIRST_DATA = 16 * 496;
/** The bytes of data that each kind of mini-transaction writes. */
export const BYTES: Record<MtrKind, number> = { undo: 64, change: 96, commit: 96 };
/** The wait events of the synchronization. */
export const EVENTS = 2048;
/** What other threads have measured when a transaction commits: the usage of the CPU in % of one core, and the average
 * time of a synchronization in microseconds. */
export type Load = { usage: number; sync: number };

/** The loads that the reader chooses from. The first three are the examples of the specification. */
export const LOADS: readonly Load[] = [
  { usage: 160, sync: 200 },
  { usage: 400, sync: 200 },
  { usage: 50, sync: 200 },
  { usage: 960, sync: 200 },
  { usage: 160, sync: 500 },
];
/** The load of a commit that names none, which the field of the loads shows at first. */
export const DEFAULT_LOAD: Load = LOADS[0];

export const loadTitle = ({ usage, sync }: Load): string =>
  `使用率(1 コア) ${usage} %、同期にかかる平均の時間 ${sync} マイクロ秒`;

/** What this page leaves out or fixes, against the specification. */
export const scaled: { name: string; real: string; here: string }[] = [
  {
    name: "1 つの mini-transaction が書くバイト数",
    real: "変更の中身で決まる",
    here: `undo ログレコードの書き込みは ${BYTES.undo} バイト、データページの変更は ${BYTES.change} バイト、コミットは ${BYTES.commit} バイト`,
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
    name: "CPU の使用率と、同期にかかる平均の時間",
    real: "マスタースレッドと同期のスレッドが測り直す",
    here: `測る処理は省き、測ってある値をコミットの前に選ぶ。使える CPU のコアは ${settings.cores} とする`,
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
