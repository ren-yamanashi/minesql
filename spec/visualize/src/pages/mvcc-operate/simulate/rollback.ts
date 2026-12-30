import { visits } from "../../operate/simulate/trace";
import { judge } from "../read-view";
import type { RowId, SessionId } from "../scale";
import { previousOf, type UndoRecord } from "../server";
import { recordText } from "./change";
import { finish } from "./finish";
import type { Trace } from "./trace";

/** Removes a row put back to one with a delete mark, unless a Read View may still need the version. */
function removeIfUnseen(trace: Trace, row: RowId, writer: number): void {
  const { isVisible, part, why } = judge(trace.server.purgeView, writer);
  trace.show({
    text: `削除マークつきに戻した行 ${row} を、消せるかを判定する`,
    note: `${isVisible ? "消せる" : "まだ消せない"}。戻したバージョンのトランザクション ID ${writer} は、パージ用の Read View の、${why}`,
    rules: [{ rule: "remove-restored-delete-marked" }, { rule: "visibility", part }],
    focus: { versions: [{ row, at: 0 }], views: ["purge"] },
  });
  if (!isVisible) return;
  trace.set({ rows: { ...trace.server.rows, [row]: undefined } });
  trace.show({
    text: `行 ${row} のレコードを消す`,
    note: "このバージョンの undo ログは、パージがもう読んだか、読んでも消すレコードが無い。ここで消さなければ、削除マークつきのレコードが残る",
    rules: [{ rule: "remove-restored-delete-marked" }],
  });
}

function undo(trace: Trace, by: SessionId, { no, kind, row, old }: UndoRecord, isFirst: boolean): void {
  const { id } = trace.transactionOf(by);
  const now = trace.server.rows[row];
  if (now === undefined) throw new Error(`no row ${row}`);
  const to = old && previousOf(now, old);
  const logKind = kind === "insert" ? "insert" : "update";
  const log = trace.server.logs.find((one) => one.kind === logKind && one.by === id);
  trace.set({ rows: { ...trace.server.rows, [row]: to } });
  trace.setLog(logKind, id, { records: log?.records.filter((record) => record.no !== no) ?? [] });
  trace.setTransaction(by, { next: no });
  trace.show({
    path: visits("rollback", ...(isFirst ? ["merge"] : []), "take", "restore"),
    text:
      to === undefined ? `行 ${row} のレコードを消す` : `行 ${row} を、トランザクション ${to.by} のバージョンに戻す`,
    note: `番号 ${no} の undo ログレコードを取り出す。種類は「${recordText[kind]}」`,
    rules: [{ rule: "rollback-actions", part: `rows.${recordText[kind]}` }],
    focus: { versions: to === undefined ? [] : [{ row, at: 0 }], sessions: [by] },
  });
  if (to !== undefined && kind === "update-deleted") removeIfUnseen(trace, row, to.by);
}

export function rollBack(trace: Trace, by: SessionId): void {
  const { id } = trace.transactionOf(by);
  const records = trace.server.logs
    .filter((log) => log.by === id && log.number === undefined)
    .flatMap((log) => log.records)
    .toSorted((one, other) => other.no - one.no);
  records.forEach((record, at) => undo(trace, by, record, at === 0));
  finish(trace, by, true);
  trace.end(id === 0 ? "トランザクションが終わった" : `トランザクション ${id} が変えた行が、すべて変更前に戻った`);
}
