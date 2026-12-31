import type { Visit } from "../../operate/simulate/trace";
import {
  byEntry,
  byKey,
  entryText,
  isOfRebuild,
  type LoggedRow,
  type NewKey,
  type RebuildRecord,
  type RowLogRecord,
  type Statement,
} from "../server";
import type { Trace } from "./trace";
import { takenBy, withEntry, withoutEntry } from "./write";
import { ROWS } from "./write-rebuild";

export const APPLY = { rule: "apply-row-log", part: "rows.2" };

/** Whether both name one row of the new table, whose primary key is id or (c, id). */
const isSameRow = (statement: Statement, row: LoggedRow, { key, value }: NewKey): boolean =>
  row.key === key && (statement !== "change primary key" || row.value === value);

function applied(statement: Statement, rows: readonly LoggedRow[], record: RebuildRecord): LoggedRow[] {
  const old = "oldKey" in record ? record.oldKey : undefined;
  const replaced = old ?? (record.kind === "削除 (作り直し)" ? undefined : record.row);
  const others = rows.filter((row) => replaced === undefined || !isSameRow(statement, row, replaced));
  if (record.kind === "削除 (作り直し)") return others;
  return [...others, record.row].toSorted(statement === "change primary key" ? byEntry : byKey);
}

function effectOf(record: RebuildRecord): string {
  if (record.kind === "挿入 (作り直し)") return `挿入の記録: id ${record.row.key} の行を、新しいテーブルに入れる`;
  if (record.kind === "削除 (作り直し)")
    return `削除の記録: id ${record.oldKey.key} の行を、削除マークを付けずに新しいテーブルから取り除く`;
  const { row, oldKey } = record;
  return oldKey === undefined
    ? `更新の記録: 主キーが変わらないので、id ${row.key} の行をその場で書き換える`
    : `更新の記録: 主キーが (${oldKey.value}, ${oldKey.key}) から (${row.value}, ${row.key}) に変わるので、行を削除してから挿入する`;
}

/** Applies the record to the index on c, from the row that the new table had to the one that it has. */
function applyToIndex(trace: Trace, old: LoggedRow | undefined, now: LoggedRow | undefined, path: Visit[]): boolean {
  const { entries } = trace.newTable;
  if (entries === undefined) return true;
  const others = old === undefined ? entries : withoutEntry(entries, old);
  const taken = now && takenBy(others, now);
  if (now !== undefined && taken !== undefined) {
    trace.setNewTable({ entries: others });
    trace.set({ failedAt: trace.server.next, next: "roll back" });
    trace.show({
      path,
      text: "c のインデックスで一意のキーが重なり、DDL が失敗する",
      note: `エントリー ${entryText(taken)} が既にあるので、エントリー ${entryText(now)} を入れられない。元のテーブルは変わらない`,
      rules: [{ rule: "apply-duplicate-key" }],
      focus: { parts: ["index"] },
    });
    return false;
  }
  trace.setNewTable({ entries: now === undefined ? others : withEntry(others, now) });
  const effects = [old && `${entryText(old)} を取り除く`, now && `${entryText(now)} を入れる`];
  trace.show({
    path,
    text: "同じ記録を、新しいテーブルの c のインデックスにも適用する",
    note: `エントリー ${effects.filter((effect) => effect !== undefined).join("。エントリー ")}`,
    rules: [{ rule: "apply-to-every-index" }],
    focus: { parts: ["index"] },
  });
  return true;
}

/** Applies the records from the oldest, and says whether it could apply them all. */
export function applyAll(
  trace: Trace,
  records: readonly RowLogRecord[],
  from: "file" | "memory",
  path: Visit[],
): boolean {
  return records.filter(isOfRebuild).every((record) => {
    const { rows } = trace.newTable;
    trace.setNewTable({ rows: applied(trace.server.statement, rows, record) });
    const now = record.kind === "削除 (作り直し)" ? undefined : record.row;
    const { key } = record.kind === "削除 (作り直し)" ? record.oldKey : record.row;
    const old = rows.find((row) => row.key === key);
    trace.show({
      path,
      note: effectOf(record),
      rules: [APPLY, { rule: "apply-by-record", part: `rows.${ROWS[record.kind]}` }],
      focus: { entries: now === undefined ? [] : [now], parts: [from] },
    });
    return applyToIndex(trace, old, now, path);
  });
}

/** Applies the block of the file that comes next. */
export function applyBlock(trace: Trace, path: Visit[]): boolean {
  const { rowLog } = trace;
  if (!applyAll(trace, rowLog.blocks[rowLog.applied], "file", path)) return false;
  trace.set({ rowLog: { ...rowLog, applied: rowLog.applied + 1 } });
  const last = trace.frames.at(-1);
  if (last !== undefined) last.server = trace.server;
  return true;
}
