import { visits } from "../../operate/simulate/trace";
import { type RowId, SEGMENTS, type SessionId } from "../scale";
import type { LogKind, Old, RecordKind, UndoLog, Version } from "../server";
import type { Trace } from "./trace";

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

/** Gives the transaction its ID and its rollback segment at its first change. */
function switchToWrite(trace: Trace, by: SessionId): void {
  const { counter: id, nextSegment: segment } = trace.server;
  const { view } = trace.transactionOf(by);
  trace.setTransaction(by, { id, segment, view: view && { ...view, creator: id } });
  trace.set({ counter: id + 1, nextSegment: segment === SEGMENTS[0] ? SEGMENTS[1] : SEGMENTS[0] });
  trace.show({
    text: `セッション ${by} のトランザクションに、ID ${id} を払い出す`,
    note:
      `最初の変更なので、読み書きに切り替える。undo テーブルスペース ${segment + 1} のロールバックセグメントを使う` +
      (view === undefined ? "" : "。自分の変更が見えるように、Read View を作ったトランザクションの ID も書き換える"),
    rules: [{ rule: "switch-steps" }, ...(view === undefined ? [] : [{ rule: "rewrite-view-creator" }])],
    focus: { sessions: [by], views: view === undefined ? [] : [by] },
  });
}

/** An insertion on a row with a delete mark is an update. */
function recordKindOf({ kind }: Change, now: Version | undefined): RecordKind {
  if (kind !== "insert") return kind;
  return now === undefined ? "insert" : "update-deleted";
}

function oldOf(change: Change, now: Version | undefined): Old | undefined {
  if (now === undefined) return undefined;
  const { value, ...rest } = now;
  return change.kind === "delete" || change.value === value ? rest : { ...rest, value };
}

const changedText = ({ kind, row }: Change, now: Version | undefined, value: number): string => {
  if (kind === "delete") return `行 ${row} に削除マークを付ける`;
  if (kind === "update") return `行 ${row} の値を、${now?.value} から ${value} に変える`;
  return now === undefined
    ? `行 ${row} を、値 ${value} で挿入する`
    : `行 ${row} の削除マークを外し、値を ${value} にする`;
};

/** Changes one row, after it writes what the row was in an undo log. */
export function changeRow(trace: Trace, by: SessionId, change: Change): void {
  const { row } = change;
  const now = trace.server.rows[row];
  if (trace.transactionOf(by).id === 0) switchToWrite(trace, by);
  const { id, segment = SEGMENTS[0], next: no, locked } = trace.transactionOf(by);

  const recordKind = recordKindOf(change, now);
  const kind: LogKind = recordKind === "insert" ? "insert" : "update";
  const log: UndoLog = trace.server.logs.find((one) => one.kind === kind && one.by === id) ?? {
    kind,
    by: id,
    segment,
    hasDeleteMark: false,
    records: [],
  };
  const isNew = log.records.length === 0;
  const written: UndoLog = {
    ...log,
    hasDeleteMark: log.hasDeleteMark || recordKind === "delete" || recordKind === "update-deleted",
    records: [...log.records, { no, kind: recordKind, row, old: oldOf(change, now) }],
  };
  trace.set({ logs: [...trace.server.logs.filter((one) => one !== log), written] });
  trace.setTransaction(by, { next: no + 1 });
  trace.show({
    path: visits(
      "modify-row",
      ...(isNew ? ["is-first-write:yes", "allocate"] : ["is-first-write:no"]),
      "write-record",
      "log-redo",
      "return-pointer",
    ),
    text: `${kind === "insert" ? "挿入 undo ログ" : "更新 undo ログ"}に、変更前の行を書く`,
    note: `番号 ${no} の undo ログレコードで、種類は「${recordText[recordKind]}」。${now === undefined ? "変更前の行は無い" : `変更前のバージョンは、トランザクション ${now.by} が書いた、値 ${now.value} のバージョン`}`,
    rules: [
      { rule: "log-by-operation", part: kind === "insert" ? "rows.挿入" : "rows.更新と削除マーク" },
      ...(recordKind === "update-deleted" ? [{ rule: "log-of-insert-over-delete-marked" }] : []),
    ],
    focus: { versions: now === undefined ? [] : [{ row, at: 0 }], logs: kind === "update" ? [id] : [], sessions: [by] },
  });

  const value = change.kind === "delete" ? (now?.value ?? 0) : change.value;
  const changed: Version = { value, isDeleted: change.kind === "delete", by: id, pointer: { kind, by: id, no } };
  trace.set({ rows: { ...trace.server.rows, [row]: changed } });
  trace.setTransaction(by, { locked: [...new Set([...locked, row])] });
  trace.show({
    path: visits("modify-row", "change-record"),
    text: changedText(change, now, value),
    note: `B+Tree のレコードが、トランザクション ${id} のバージョンになる${now === undefined ? "" : "。変更前のバージョンは、undo ログレコードから作れる間だけ残る"}`,
    rules: [{ rule: "record-system-columns" }],
    focus: { versions: [{ row, at: 0 }] },
  });
  trace.end(`行 ${row} に、トランザクション ${id} のバージョンが加わった`);
}
