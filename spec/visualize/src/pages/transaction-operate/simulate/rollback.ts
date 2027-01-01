import type { RuleRef } from "../../operate/model-text";
import type { Name } from "../scale";
import type { RowLock, UndoRecord } from "../server";
import type { Trace } from "./trace";

const isInserted = ({ row }: RowLock, records: readonly UndoRecord[]): boolean =>
  records.some((record) => record.kind === "insert" && record.row === row);

/** Undoes the changes from the newest one down to the undo log record with the number `limit`, in one step. */
export function undoTo(trace: Trace, name: Name, limit: number, others: RuleRef[] = []): void {
  const { undo } = trace.of(name);
  const records = undo.filter(({ no }) => no >= limit).toReversed();
  const rows = { ...trace.server.rows };
  for (const { kind, row } of records) if (kind === "update") rows[row] = rows[row].slice(1);
  trace.update({ rows });
  const { ending, locks } = trace.of(name);
  const isWhole = ending !== undefined;
  trace.set(name, {
    undo: undo.filter(({ no }) => no < limit),
    next: limit,
    // An implicit lock goes with its record, which the rollback of the whole transaction does not convert
    locks: locks.filter((lock) => !(lock.kind === "implicit" && isInserted(lock, records))),
  });
  const numbers = records.map(({ no }) => no).join("、");
  trace.show({
    text:
      records.length === 0
        ? "戻す undo ログレコードは無い"
        : `番号 ${numbers} の undo ログレコードで、変更を${records.length > 1 ? "新しい順に" : ""}戻す`,
    note:
      records.length === 0
        ? `この${isWhole ? "トランザクション" : "ステートメント"}の変更で、戻していないものは無い`
        : `${isWhole ? "undo ログレコードの番号の下限は 0" : `セーブポイントの番号は ${limit}`}。次の undo ログレコードの番号も ${limit} に戻る`,
    rules: [
      ...others,
      ...(records.length === 0
        ? []
        : [
            { rule: "same-rollback" },
            { rule: "rollback-order" },
            { rule: isWhole ? "whole-rollback-bound" : "savepoint-lower-bound" },
          ]),
    ],
    focus: { names: [name], endings: isWhole ? [name] : [] },
  });
}

/** Undoes the changes of the statement alone. The row locks stay. */
export function rollBackStatement(trace: Trace, name: Name): void {
  const { undo, savepoint, locks } = trace.of(name);
  const records = undo.filter(({ no }) => no >= savepoint);
  const implicit = locks.filter((lock) => lock.kind === "implicit" && isInserted(lock, records));
  if (implicit.length > 0) {
    trace.set(name, { locks: locks.map((lock) => (implicit.includes(lock) ? { ...lock, kind: "X" } : lock)) });
    trace.show({
      text: "戻すレコードの暗黙のロックを、通常の行ロックに変える",
      note: `挿入した行 ${implicit.map(({ row }) => row).join("、")} を戻す前に、X のレコードロックを作る`,
      rules: [{ rule: "convert-implicit" }],
      focus: { names: [name] },
    });
  }
  const now = trace.of(name).locks;
  const isGone = (lock: RowLock): boolean => lock.kind === "X" && isInserted(lock, records);
  trace.set(name, { statement: undefined, locks: now.map((lock) => (isGone(lock) ? { ...lock, kind: "gap" } : lock)) });
  undoTo(trace, name, savepoint, [{ rule: "rollback-instruction" }, { rule: "statement-rollback-keeps-locks" }]);
}
