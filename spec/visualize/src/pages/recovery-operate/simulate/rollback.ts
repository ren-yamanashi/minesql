import { visits } from "../../operate/simulate/trace";
import type { TransactionId } from "../scale";
import { inState, pageName, pageOf, rowOf, undoOf, undoPageOf } from "../server";
import { endTransaction } from "./change";
import { commitMtr, setTransaction } from "./redo";
import type { Trace } from "./trace";

/** Undoes the changes of the transaction from the newest one, and ends it like a commit. */
export function rollBack(trace: Trace, id: TransactionId): void {
  const undoPage = undoPageOf(id);
  const { records } = undoOf(trace.server, id);
  for (const [index, { row, old }] of [...records.entries()].reverse()) {
    const page = pageOf(row);
    const now = rowOf(trace.server, row);
    const isNewest = index === records.length - 1;
    const isHere = now.by === id && now.nth === index + 1;
    if (isHere) commitMtr(trace, id, [{ page, change: { kind: "row", row, to: old } }]);
    trace.show({
      path: visits("rollback", ...(isNewest ? ["merge"] : []), "take", "restore"),
      text: isHere ? `行 ${row} を、${now.value} から ${old.value} に戻す` : `行 ${row} の undo ログレコードを飛ばす`,
      note: isHere
        ? `${pageName(undoPage)} の新しい undo ログレコードから順に、変更前の値を取り出す。戻す変更も、redo ログに記録する`
        : "行のロールバックポインタが、この undo ログレコードを指していない。この変更は、行に入っていない",
      rules: isNewest ? ["rollback-active-whole"] : [],
      focus: { pages: [undoPage, page], transactions: [id], parts: isHere ? ["log"] : [] },
    });
  }
  endTransaction(trace, id);
  setTransaction(trace, { id, state: "rolled-back" });
  trace.show({
    text: `トランザクション ${id} を、コミットと同じ手順で終える`,
    note: "undo ログの状態を「取っておく」に変え、undo ログを History List に入れる。次の起動では、もう復元されない",
    rules: ["rollback-as-usual"],
    focus: { pages: [undoPage, "header"], transactions: [id], parts: ["log"] },
  });
}

/** The restored transaction that the background thread rolls back next. */
export const nextRestored = (trace: Pick<Trace, "memory">): TransactionId | undefined =>
  inState(trace.memory, "restored").at(-1);
