import { visits } from "../../operate/simulate/trace";
import type { SessionId } from "../scale";
import { type Level, purgeQueueOf, type UndoLog } from "../server";
import type { Trace } from "./trace";

export function begin(trace: Trace, by: SessionId, level: Level): void {
  trace.set({ sessions: { ...trace.server.sessions, [by]: { level, id: 0, next: 0, locked: [] } } });
  trace.show({
    text: `セッション ${by} で、${level} のトランザクションを始める`,
    note: `ID は最初の変更で払い出す。Read View は、${level === "REPEATABLE READ" ? "" : "ステートメントごとに"}最初の Consistent Read で作る`,
    rules: [{ rule: "view-creation", part: `rows.${level}` }],
    focus: { sessions: [by] },
  });
  trace.end("まだ、ID も Read View も無い");
}

function addToHistory(trace: Trace, { by: id, segment }: UndoLog, isRollback: boolean): void {
  const number = trace.server.counter;
  const isQueued = purgeQueueOf(trace.server).some((queued) => queued.segment === segment);
  trace.set({ counter: number + 1 });
  trace.setLog("update", id, { number });
  trace.show({
    path: visits("commit", "write-undo-state"),
    text: `トランザクション番号 ${number} を取り、更新 undo ログを History List に入れる`,
    note: `番号は、ID と同じカウンタから取る。undo テーブルスペース ${segment + 1} の History List の先頭に入れる`,
    rules: [
      { rule: "number-timing" },
      { rule: isRollback ? "rollback-ends-as-commit" : "to-history-on-commit" },
      ...(isQueued ? [] : [{ rule: "enqueue-on-commit" }]),
    ],
    focus: { logs: [id] },
  });
}

/** Ends the transaction, which a rollback does as a commit does. */
export function finish(trace: Trace, by: SessionId, isRollback: boolean): void {
  const { id, view } = trace.transactionOf(by);
  const update = trace.server.logs.find((log) => log.kind === "update" && log.by === id);
  if (update !== undefined) addToHistory(trace, update, isRollback);
  trace.closeView(by);
  trace.set({
    sessions: { ...trace.server.sessions, [by]: undefined },
    logs: trace.server.logs.filter((log) => log.kind !== "insert" || log.by !== id),
  });
  const changes = isRollback ? "変更は、もう戻してある" : "これから作る Read View には、この変更が見える";
  const closed = view === undefined ? "Read View は持っていない" : "Read View を閉じる";
  trace.show({
    path:
      id === 0
        ? []
        : visits(
            "commit",
            ...(update === undefined ? ["write-undo-state"] : []),
            "commit-mini-transaction",
            "leave-ids",
            "leave-table-and-numbers",
            "release-locks",
            "dispose-insert-undo",
            "back-to-not-started",
          ),
    text: id === 0 ? `セッション ${by} のトランザクションを終える` : `トランザクション ${id} を終える`,
    note:
      id === 0
        ? `書き込んでいないので、トランザクション番号を取らない。${closed}`
        : `ID を、進行中の ID から外す。${closed}。${update === undefined ? "更新 undo ログが無いので、トランザクション番号を取らない" : changes}`,
    rules: [
      ...(id === 0 ? [{ rule: "commit-without-write" }] : []),
      ...(isRollback && id !== 0 ? [{ rule: "whole-rollback-end" }] : []),
    ],
    focus: { sessions: [by] },
  });
}

export function commit(trace: Trace, by: SessionId): void {
  const { id } = trace.transactionOf(by);
  finish(trace, by, false);
  trace.end(id === 0 ? "トランザクションが終わった" : `トランザクション ${id} の変更が確定した`);
}
