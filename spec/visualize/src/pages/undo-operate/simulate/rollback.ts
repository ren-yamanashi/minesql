import { visits } from "../../operate/simulate/trace";
import { type PlacedRecord, recordsOf, type Row } from "../server";
import { recordText } from "./change";
import { finish, hasUndoLog } from "./finish";
import { truncateLogs } from "./log";
import type { Trace } from "./trace";

/** The row that the undo log record makes of the row, or nothing where the change was an insertion. */
function restored(now: Row, { record: { old } }: PlacedRecord): Row | undefined {
  return old === undefined ? undefined : { ...now, ...old, value: old.value ?? now.value };
}

const restoredText = (now: Row, { record: { row, kind } }: PlacedRecord, to: Row | undefined): string => {
  if (to === undefined) return `行 ${row} のレコードを消す`;
  if (kind === "delete") return `行 ${row} の削除マークを外す`;
  return kind === "update"
    ? `行 ${row} の値を、${now.value} から ${to.value} に戻す`
    : `行 ${row} を、値 ${to.value} の削除マークつきに戻す`;
};

function undo(trace: Trace, placed: PlacedRecord): void {
  const { record, pointer } = placed;
  const { row, no, kind } = record;
  const now = trace.server.rows[row];
  if (now === undefined) throw new Error(`no row ${row}`);
  const to = restored(now, placed);
  trace.server = { ...trace.server, rows: { ...trace.server.rows, [row]: to } };
  trace.setTransaction({ next: no });
  trace.show({
    path: visits("rollback", "take", "restore"),
    text: restoredText(now, placed, to),
    note:
      `番号 ${no} の undo ログレコードを取り出す。種類は「${recordText[kind]}」。` +
      (to === undefined
        ? "挿入の前には行が無かった"
        : "トランザクション ID とロールバックポインタも、undo ログレコードが持つ変更前のものに戻す") +
      (kind === "update-deleted" ? "。このシミュレーションでは、戻したレコードを消さずに残す" : ""),
    rules: [
      { rule: "rollback-actions", part: `rows.${recordText[kind]}` },
      ...(to === undefined ? [] : [{ rule: "restore-value-source" }]),
      ...(kind === "update-deleted" ? [{ rule: "remove-restored-delete-marked" }] : []),
    ],
    focus: { rows: [row], records: [pointer], sessions: [trace.session] },
  });
}

/** Undoes the changes of the transaction from the newest one, down to the number. */
function undoTo(trace: Trace, limit: number, isWhole: boolean): void {
  const records = recordsOf(trace.server, trace.transaction).filter(({ record }) => record.no >= limit);
  if (records.length === 0) return;
  trace.show({
    path: visits("rollback", "merge"),
    note: `番号の大きい方から、番号 ${limit} まで戻す。${isWhole ? "トランザクション全体を戻すときの下限は 0" : `${limit} は、ステートメントの開始時点に記録した番号`}`,
    rules: [{ rule: "rollback-order" }, { rule: isWhole ? "whole-rollback-bound" : "statement-rollback" }],
    focus: { records: records.map(({ pointer }) => pointer), sessions: [trace.session] },
  });
  for (const placed of records.toReversed()) undo(trace, placed);
  truncateLogs(trace);
  trace.show({
    text: "戻し終えた undo ログレコードを、undo ログの末尾から切り捨てる",
    note: `足したページが空になれば、解放する。次の undo ログレコードの番号は ${limit} になる`,
    rules: [
      { rule: "truncate-undone-records" },
      { rule: "free-emptied-page" },
      { rule: "record-number-after-rollback" },
    ],
    focus: { slots: [...trace.slotFocus("insert"), ...trace.slotFocus("update")], sessions: [trace.session] },
  });
}

export function rollBackStatement(trace: Trace): void {
  const { id, savepoint } = trace.transaction;
  undoTo(trace, savepoint, false);
  trace.show({
    text: `トランザクション ${id} を続ける`,
    note: "前のステートメントまでの変更は残る。戻した行の行ロックは、トランザクションが終わるまで持ち続ける",
    rules: [{ rule: "statement-rollback-keeps-locks" }],
    focus: { sessions: [trace.session], rows: trace.transaction.locked },
  });
  trace.end("今のステートメントが変えた行が、ステートメントの開始時点に戻った");
}

export function rollBack(trace: Trace): void {
  const { id } = trace.transaction;
  const hasWritten = hasUndoLog(trace);
  undoTo(trace, 0, true);
  finish(trace, true);
  trace.end(
    hasWritten
      ? `トランザクション ${id} が変えた行が、すべて変更前に戻った`
      : `トランザクション ${id} が終わった。変えた行は無い`,
  );
}
