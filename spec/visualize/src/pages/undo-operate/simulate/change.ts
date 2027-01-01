import { visits } from "../../operate/simulate/trace";
import { type RowId, SEGMENTS } from "../scale";
import type { LogKind, Old, RecordKind, Row } from "../server";
import { allocateLog, hasLogFor, kindText, refuseLog, writeRecord } from "./log";
import type { Trace } from "./trace";

/** What a statement does to one row. */
export type Change =
  | { kind: "insert"; row: RowId; value: number }
  | { kind: "update"; row: RowId; value: number }
  | { kind: "delete"; row: RowId };

export const recordText: Record<RecordKind, string> = {
  insert: "挿入",
  update: "既存の行の更新",
  "update-deleted": "削除マークつきの行の更新",
  delete: "削除マーク",
};

/** Gives the session a transaction with its ID and its rollback segment. */
function begin(trace: Trace): void {
  const { counter, nextSegment, sessions } = trace.server;
  trace.server = {
    ...trace.server,
    counter: counter + 1,
    nextSegment: nextSegment === SEGMENTS[0] ? SEGMENTS[1] : SEGMENTS[0],
    sessions: {
      ...sessions,
      [trace.session]: { id: counter, segment: nextSegment, next: 0, savepoint: 0, slots: {}, locked: [] },
    },
  };
  trace.show({
    text: `トランザクション ${counter} を始める`,
    note: `トランザクション ID ${counter} を払い出し、undo テーブルスペース ${nextSegment + 1} のロールバックセグメントを割り当てる。次のトランザクションには、もう一方を割り当てる`,
    rules: [{ rule: "switch-steps" }, { rule: "assign-segment" }],
    focus: { sessions: [trace.session] },
  });
}

/** The undo log record that the change of the row needs. An insertion on a row with a delete mark is an update. */
function recordKindOf(change: Change, now: Row | undefined): RecordKind {
  if (change.kind !== "insert") return change.kind;
  return now === undefined ? "insert" : "update-deleted";
}

function oldOf(change: Change, now: Row | undefined): Old | undefined {
  if (now === undefined) return undefined;
  const { value, ...rest } = now;
  const isReplaced = change.kind !== "delete" && change.value !== value;
  return isReplaced ? { ...rest, value } : rest;
}

const oldText = (row: RowId, old: Old | undefined): string => {
  if (old === undefined) return `行 ${row} の主キーだけを書く。変更前の行は無い`;
  const kept = "変更前のトランザクション ID とロールバックポインタ";
  if (old.value === undefined) return `行 ${row} の${kept}を書く。値は変わらないので書かない`;
  return `行 ${row} の変更前の値 ${old.value} と、${kept}を書く`;
};

const changedText = ({ kind, row }: Change, now: Row | undefined, { value }: Row): string => {
  if (kind === "delete") return `行 ${row} に削除マークを付ける`;
  if (now === undefined) return `行 ${row} を、値 ${value} で挿入する`;
  return kind === "insert"
    ? `行 ${row} の削除マークを外し、値を ${value} にする`
    : `行 ${row} の値を、${now.value} から ${value} に変える`;
};

/** Changes one row, after it writes what the row was in an undo log. */
export function changeRow(trace: Trace, change: Change): void {
  const { row } = change;
  const now = trace.server.rows[row];
  if (trace.server.sessions[trace.session] === undefined) begin(trace);

  const recordKind = recordKindOf(change, now);
  const kind: LogKind = recordKind === "insert" ? "insert" : "update";
  if (!hasLogFor(trace, kind)) return refuseLog(trace, kind, row);
  const isAllocated = allocateLog(trace, kind);
  const { next: no, id, locked } = trace.transaction;
  const old = oldOf(change, now);
  const pointer = writeRecord(trace, kind, { no, kind: recordKind, row, old });
  trace.show({
    path: visits(
      "modify-row",
      ...(isAllocated ? [] : ["is-first-write:no"]),
      "write-record",
      "log-redo",
      "return-pointer",
    ),
    text: `${kindText[kind]}に、番号 ${no} の undo ログレコードを書く`,
    note: `種類は「${recordText[recordKind]}」。${oldText(row, old)}`,
    rules: [
      ...(recordKind === "update-deleted"
        ? [{ rule: "insert-equal-key-delete-marked" }, { rule: "log-of-insert-over-delete-marked" }]
        : []),
      { rule: "log-by-operation", part: kind === "insert" ? "rows.挿入" : "rows.更新と削除マーク" },
      { rule: no === 0 ? "record-number" : "record-number-increment" },
      { rule: "own-mini-transaction" },
    ],
    focus: { records: [pointer], rows: [row], sessions: [trace.session] },
  });

  const value = change.kind === "delete" ? (now?.value ?? 0) : change.value;
  const changed: Row = { value, isDeleted: change.kind === "delete", by: id, pointer };
  trace.server = { ...trace.server, rows: { ...trace.server.rows, [row]: changed } };
  trace.setTransaction({ locked: [...new Set([...locked, row])] });
  trace.show({
    path: visits("modify-row", "change-record"),
    text: changedText(change, now, changed),
    note: `行に、トランザクション ID ${id} と、今書いた undo ログレコードを指すロールバックポインタを書く`,
    rules: [{ rule: "record-system-columns" }, { rule: "undo-redo-before-data" }],
    focus: { rows: [row], records: [pointer] },
  });
  trace.end(`${changedText(change, now, changed)}処理が終わった。ロールバックすれば、変更前に戻る`);
}
