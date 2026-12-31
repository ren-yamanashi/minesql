import { visits } from "../../operate/simulate/trace";
import type { TransactionId } from "../scale";
import {
  currentLsn,
  endOf,
  historyOf,
  pageName,
  pageOf,
  type Row,
  type RowId,
  rowOf,
  syncedLsn,
  undoOf,
  undoPageOf,
} from "../server";
import { commitMtr, namesOf, setTransaction, sync } from "./redo";
import { LIMITS_FROM_1, type Trace } from "./trace";

/** The value says whose change it is: the 2nd change of the transaction 3 writes 302. */
const valueOf = (by: TransactionId, nth: number): number => by * 100 + nth;

/** Turns the change down, which a startup with a level of the forced recovery or a read-only one makes the server do. */
function refuse(trace: Trace, by: TransactionId, row: RowId): string {
  const { force, isReadOnly } = trace.memory;
  const reasons = [
    ...(force === 0 ? [] : [`リカバリを強制する段階 ${force} で起動している`]),
    ...(isReadOnly ? ["読み取り専用で起動している"] : []),
  ];
  trace.show({
    text: `行 ${row} の変更をエラーにする`,
    note: `${reasons.join("。")}。行も undo ログも変えない`,
    rules: [...(force === 0 ? [] : [LIMITS_FROM_1]), ...(isReadOnly ? ["read-only-write-error"] : [])],
    focus: { pages: [pageOf(row)], transactions: [by] },
  });
  return `行 ${row} は ${rowOf(trace.server, row).value} のまま変わらない`;
}

export function change(trace: Trace, by: TransactionId, row: RowId): string {
  if (trace.memory.force > 0 || trace.memory.isReadOnly) return refuse(trace, by, row);
  const old = rowOf(trace.server, row);
  const nth = undoOf(trace.server, by).records.length + 1;
  const undoPage = undoPageOf(by);
  commitMtr(trace, by, [{ page: undoPage, change: { kind: "undo-record", nth, record: { row, old } } }]);
  setTransaction(trace, { id: by, state: "active" });
  trace.show({
    path:
      nth === 1
        ? visits("modify-row", "is-first-write:yes", "allocate", "write-record", "log-redo")
        : visits("modify-row", "is-first-write:no", "write-record", "log-redo"),
    text: `${pageName(undoPage)} に、行 ${row} の変更前の値 ${old.value} を書く`,
    note: "この変更だけで 1 つの mini-transaction にする。redo ログレコードは、行を変える redo ログレコードより前に並ぶ",
    rules: ["own-mini-transaction", "undo-redo-before-data"],
    focus: { pages: [undoPage], transactions: [by], parts: ["log"] },
  });

  const to: Row = { value: valueOf(by, nth), by, nth };
  commitMtr(trace, by, [{ page: pageOf(row), change: { kind: "row", row, to } }]);
  trace.show({
    path: visits("modify-row", "return-pointer", "change-record"),
    text: `${pageName(pageOf(row))} の行 ${row} を、${old.value} から ${to.value} に変える`,
    note: "変わるのはメモリのページだけ。データファイルのページは、書き出すまで古いまま残る",
    rules: ["copy-on-commit"],
    focus: { pages: [pageOf(row)], transactions: [by], parts: ["log"] },
  });
  return `行 ${row} は ${to.value}。この変更は、まだメモリにしか無い`;
}

/** The end of a transaction, which a commit and a rollback share. Returns the end LSN of its mini-transaction. */
export const endTransaction = (trace: Trace, id: TransactionId): number =>
  commitMtr(trace, id, [
    { page: undoPageOf(id), change: { kind: "undo-end" } },
    { page: "header", change: { kind: "history", to: [id, ...historyOf(trace.server)] } },
  ]);

export function commit(trace: Trace, id: TransactionId): string {
  const commitLsn = endTransaction(trace, id);
  setTransaction(trace, { id, state: "waiting", commitLsn });
  trace.show({
    text: "undo ログの状態を「取っておく」に変え、undo ログを History List に入れる",
    note: "2 つのページの変更を、1 つの mini-transaction にまとめる。redo ログレコードが 2 つあるので、並びの終わりに区切りを付ける",
    rules: ["to-history-on-commit", "mini-transaction-end-mark"],
    focus: { pages: [undoPageOf(id), "header"], transactions: [id], parts: ["log"] },
  });
  trace.show({
    text: `redo ログが LSN ${commitLsn} まで同期されるのを待つ`,
    note: "この mini-transaction の終わりまでディスクに届けば、クラッシュしても変更が残る",
    rules: ["commit-waits-sync"],
    focus: { transactions: [id], parts: ["log"] },
  });
  return `トランザクション ${id} は同期を待っていて、コミットの完了をまだ返していない`;
}

export function syncRedo(trace: Trace, upTo: "all" | "one"): string {
  const { log } = trace.memory;
  const lsn = upTo === "one" ? endOf(log[0]) : currentLsn(trace.disk, trace.memory);
  const returned = sync(trace, lsn);
  const last = trace.disk.redo.at(-1);
  const isMiddle = last !== undefined && !last.isAlone && last.page !== undefined;
  trace.show({
    text: `redo ログを、LSN ${lsn} まで同期する`,
    note: isMiddle
      ? "mini-transaction の途中までしか届いていない。ここでクラッシュすると、この mini-transaction は適用されない"
      : "ログバッファの redo ログレコードが、redo ログファイルに届く",
    focus: { parts: ["redo", "log"] },
  });
  if (returned.length > 0) {
    trace.show({
      text: `${namesOf(returned)} が、コミットの完了を返す`,
      note: "同期が済んだ LSN が、コミットの mini-transaction の終わりに届いた",
      rules: ["commit-waits-sync"],
      focus: { transactions: returned, parts: ["redo"] },
    });
  }
  return `ディスクにある redo ログは、LSN ${syncedLsn(trace.disk)} まで`;
}
