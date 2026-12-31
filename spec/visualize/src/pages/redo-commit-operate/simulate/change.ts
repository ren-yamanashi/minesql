import type { RuleRef } from "../../operate/model-text";
import { visits } from "../../operate/simulate/trace";
import {
  addToFlushList,
  copiedLsn,
  copy,
  endOf,
  isInFlushList,
  type Mtr,
  pageOf,
  passesBlock,
  reserve,
  setTransaction,
  startOf,
} from "../log";
import { BYTES, type TransactionId } from "../scale";
import type { Trace } from "./trace";

const steps = (...names: string[]) => visits("mini-transaction-commit", ...names);

const nameOf = (id: TransactionId): string => `トランザクション ${id}`;

/** What a note says after the range of a mini-transaction that goes over the end of the data part of a log block. */
export const PAST = "。ログブロックのデータ部の終わりに届くので、LSN はチェックサムとヘッダーの 16 バイトの分も進む";

/** Writes the undo log record of the change, in a mini-transaction of its own that commits here. */
function commitUndo(trace: Trace, id: TransactionId): void {
  const page = pageOf(id, "undo");
  const reserved = reserve(trace.log, id, "undo");
  const mtr = reserved.mtrs.at(-1) as Mtr;
  const end = endOf(mtr);
  const log = addToFlushList(copy(reserved, mtr), page, mtr);
  trace.log = setTransaction(log, id, { state: "active", commitLsn: undefined });
  trace.show({
    path: steps("modify", "reserve", "copy", "add-to-flush-list", "release"),
    text: "undo ログレコードを書く mini-transaction を、先にコミットする",
    note: `${page} に、変更前の値を持つ undo ログレコードを書く。この mini-transaction の redo ログレコードは LSN ${startOf(mtr)} から ${end} に入り、データページの redo ログレコードより前の LSN に並ぶ${passesBlock(mtr) ? PAST : ""}。${page} の最新の変更の LSN は、終了 LSN の ${end} になる`,
    rules: [
      { rule: "undo-first" },
      { rule: "newest-modification-lsn" },
      ...(reserved.mtrs.length === 1 ? [{ rule: "initial-lsn" }] : []),
      ...(passesBlock(mtr) ? [{ rule: "lsn-in-data-part" }] : []),
    ],
    focus: { transactions: [id], parts: ["log-buffer", "flush-list"] },
  });
}

/** Writes the undo log record, then changes the page of the transaction and reserves the range of its records in the
 * log buffer. */
export function reserveChange(trace: Trace, id: TransactionId): void {
  commitUndo(trace, id);
  const page = pageOf(id, "change");
  const focus = { transactions: [id] };
  trace.log = setTransaction(trace.log, id, { state: "active", latched: page, commitLsn: undefined });
  trace.show({
    path: steps("modify"),
    note: `${nameOf(id)} の mini-transaction が、${page} の X ラッチを取って書き換える。redo ログレコードは mini-transaction の中に溜め、ログバッファにはまだ書かない`,
    rules: [{ rule: "collect-records" }],
    focus,
  });
  trace.log = setTransaction(reserve(trace.log, id, "change"), id, { state: "copying" });
  const mtr = trace.log.mtrs.at(-1) as Mtr;
  const isPastBlock = passesBlock(mtr);
  trace.show({
    path: steps("reserve"),
    note: `${BYTES.change} バイトの領域を予約する。開始 LSN は ${startOf(mtr)}、終了 LSN は ${endOf(mtr)}。redo ログの先頭からのデータのバイト数は ${mtr.data.from} から ${mtr.data.to} に進む${isPastBlock ? PAST : ""}`,
    rules: [
      { rule: "reserve-on-commit" },
      { rule: "reserve-by-data-bytes" },
      { rule: "lsn-from-data-bytes" },
      ...(isPastBlock ? [{ rule: "lsn-in-data-part" }] : []),
    ],
    focus: { ...focus, parts: ["log-buffer"] },
  });
}

/** Ends an operation between the reservation and the copy. */
export function stopBeforeCopy(trace: Trace, id: TransactionId): void {
  trace.show({
    text: "redo ログレコードをコピーする前で止まる",
    note: `${nameOf(id)} が予約した領域は、まだコピーしていない隙間になる。ほかのトランザクションは、この隙間の後ろの領域を予約してコピーできる`,
    rules: [{ rule: "concurrent-copy" }],
    focus: { transactions: [id], parts: ["log-buffer"] },
    result: `${nameOf(id)} は、コピーする前で止まっている`,
  });
}

/** Copies the records of the transaction to the range it reserved, and ends its mini-transaction. */
export function copyChange(trace: Trace, id: TransactionId): void {
  const mtr = trace.log.mtrs.find(({ by, isCopied }) => by === id && !isCopied);
  if (mtr === undefined) return;
  const page = pageOf(id, "change");
  const start = startOf(mtr);
  const focus = { transactions: [id] };
  trace.log = setTransaction(copy(trace.log, mtr), id, { state: "active" });
  const copied = copiedLsn(trace.log);
  trace.show({
    path: steps("copy"),
    note: `予約した領域に redo ログレコードをコピーする。隙間なくコピーし終えた位置は ${copied}${copied < endOf(mtr) ? " のまま。前の領域を予約した mini-transaction が、まだコピーしていない" : " になる"}`,
    rules: [{ rule: "copy-on-commit" }, { rule: "concurrent-copy" }],
    focus: { ...focus, parts: ["log-buffer"] },
  });
  const wasDirty = isInFlushList(trace.log, page);
  const isOutOfOrder = !wasDirty && trace.log.flush.some(({ lsn }) => lsn > start);
  trace.log = addToFlushList(trace.log, page, mtr);
  const added = `${page} を、最初の変更の LSN ${start} と一緒にフラッシュリストの先頭に入れる`;
  const newest = `最新の変更の LSN は、この mini-transaction の終了 LSN の ${endOf(mtr)} になる`;
  const rules: RuleRef[] = [{ rule: "copy-on-commit" }, { rule: "newest-modification-lsn" }];
  trace.show({
    path: steps("add-to-flush-list"),
    note: wasDirty
      ? `${page} はすでにダーティーなので、フラッシュリストの中の位置と最初の変更の LSN は変わらない。${newest}`
      : isOutOfOrder
        ? `${added}。先に入ったページの LSN の方が大きいので、LSN の順が前後する。${newest}`
        : `${added}。${newest}`,
    rules: isOutOfOrder ? [...rules, { rule: "flush-order-window" }] : rules,
    focus: { ...focus, parts: ["flush-list"] },
  });
  trace.log = setTransaction(trace.log, id, { state: "active", latched: undefined });
  trace.show({
    path: steps("release"),
    note: `${page} の X ラッチを解放する。変更の redo ログは、まだログバッファにだけある`,
    rules: [{ rule: "release-after-copy" }],
    focus,
    result: `${nameOf(id)} が ${page} を変更した。redo ログの LSN は ${start} から ${endOf(mtr)}`,
  });
}
