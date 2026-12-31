import type { RuleRef } from "../../operate/model-text";
import { type Visit, visits } from "../../operate/simulate/trace";
import { FULL_CELLS } from "../scale";
import {
  isHeader,
  type LogKind,
  type LogState,
  type Segment,
  slotOf,
  type UndoLog,
  type UndoPage,
  usedCells,
} from "../server";
import { kindText } from "./log";
import type { Trace } from "./trace";

/** The state that an undo log takes at the end of its transaction, and the row of the rule that gives it. */
function stateAtEnd(log: UndoLog): { state: LogState; rule: RuleRef } {
  const state =
    log.pages.length === 1 && usedCells(log) < FULL_CELLS ? "kept" : log.kind === "insert" ? "to-free" : "to-purge";
  const row = { kept: 1, "to-free": 2, "to-purge": 3 }[state];
  return { state, rule: { rule: "log-state-at-end", part: `rows.${row}` } };
}

const stateText: Record<LogState, string> = {
  active: "進行中",
  kept: "取っておく",
  "to-free": "解放する",
  "to-purge": "パージを待つ",
};

function setStateAtEnd(trace: Trace, kind: LogKind, log: UndoLog, path: Visit[], rules: RuleRef[]): UndoLog {
  const { state, rule } = stateAtEnd(log);
  const ended = { ...log, state };
  trace.setSlot(trace.transaction.slots[kind] ?? 0, ended);
  trace.show({
    path,
    text: `${kindText[kind]}の状態を「${stateText[state]}」に変える`,
    note: `${log.pages.length} ページで、先頭ページの使用量は ${usedCells(log)} マス。1 ページに収まり、使用量が 3/4 (${FULL_CELLS} マス) 未満なら取っておく`,
    rules: [rule, ...rules],
    focus: { slots: trace.slotFocus(kind) },
  });
  return ended;
}

function numbered(page: UndoPage, at: number, number: number): UndoPage {
  return {
    ...page,
    cells: page.cells.map((cell, index) => (index === at && isHeader(cell) ? { ...cell, number } : cell)),
  };
}

function addToHistory(trace: Trace, log: UndoLog, number: number): void {
  const { id, segment, slots } = trace.transaction;
  const [first, ...rest] = log.pages;
  const at = first.cells.findLastIndex(isHeader);
  const ended: UndoLog = { ...log, pages: [numbered(first, at, number), ...rest] };
  const isKept = log.state === "kept";
  const { history, waiting }: Segment = trace.segment;
  const slotFocus = trace.slotFocus("update");
  trace.setSlot(slots.update ?? 0, isKept ? ended : undefined);
  trace.setSegment({
    history: [{ by: id, number, page: first.number, at }, ...history],
    waiting: isKept ? waiting : [ended, ...waiting],
  });
  trace.show({
    text: "更新 undo ログを、History List の先頭に入れる",
    note: isKept
      ? "取っておく更新 undo ログも、History List に入れる。undo スロットは空けない"
      : `undo スロットを空きに戻し、ヘッダーのページ数に ${log.pages.length} を足す。undo ログは、パージが消すまで残る`,
    rules: [
      { rule: "to-history-on-commit" },
      { rule: isKept ? "commit-kept-log" : "commit-page-count" },
      { rule: "history-order" },
    ],
    focus: { histories: [segment], slots: slotFocus },
  });
}

/** Whether the transaction has an undo log, which it lacks when its only changes returned an error. */
export const hasUndoLog = ({ transaction: { slots } }: Trace): boolean =>
  slots.insert !== undefined || slots.update !== undefined;

/** Ends a transaction that has an ID and no undo log, as a commit that wrote nothing does. */
function finishWithoutWrite(trace: Trace, isRollback: boolean): void {
  const { id } = trace.transaction;
  trace.server = { ...trace.server, sessions: { ...trace.server.sessions, [trace.session]: undefined } };
  trace.show({
    text: `トランザクション ${id} を終える`,
    note: "undo ログを持たないので、mini-transaction も redo ログも使わない。変えた行も無い",
    rules: [
      { rule: "commit-without-write-order", part: "rows.2" },
      ...(isRollback ? [{ rule: "whole-rollback-end" }] : []),
    ],
    focus: { sessions: [trace.session] },
  });
}

/** Ends the transaction, which a rollback does as a commit does. */
export function finish(trace: Trace, isRollback: boolean): void {
  if (!hasUndoLog(trace)) return finishWithoutWrite(trace, isRollback);
  const { id, slots } = trace.transaction;
  const insert = slotOf(trace.server, trace.transaction, "insert");
  const update = slotOf(trace.server, trace.transaction, "update");
  const isRolledBack: RuleRef[] = isRollback ? [{ rule: "rollback-cleanup" }] : [];
  const path = visits("commit", "write-undo-state");

  if (insert !== undefined) setStateAtEnd(trace, "insert", insert, path, isRolledBack);
  if (update !== undefined) {
    const number = trace.server.counter;
    trace.server = { ...trace.server, counter: number + 1 };
    trace.show({
      path: insert === undefined ? path : [],
      text: `トランザクション番号 ${number} を取る`,
      note: "トランザクション ID と同じカウンタから取る。番号は、コミットの順を表す",
      rules: [{ rule: "number-before-state" }, ...(isRollback ? [{ rule: "rollback-ends-as-commit" }] : [])],
      focus: { sessions: [trace.session] },
    });
    const ended = setStateAtEnd(trace, "update", update, [], insert === undefined ? isRolledBack : []);
    addToHistory(trace, ended, number);
  }

  const isFreed = insert !== undefined && stateAtEnd(insert).state === "to-free";
  if (isFreed) trace.setSlot(slots.insert ?? 0, undefined);
  trace.server = { ...trace.server, sessions: { ...trace.server.sessions, [trace.session]: undefined } };
  trace.show({
    path: visits(
      "commit",
      "commit-mini-transaction",
      "leave-ids",
      "leave-table-and-numbers",
      "release-locks",
      "dispose-insert-undo",
      "back-to-not-started",
    ),
    text: `トランザクション ${id} を終える`,
    note: `行ロックを解放する。${isFreed ? "挿入 undo ログのページを解放し、undo スロットを空きに戻す" : "ほかのトランザクションが、変えた行を操作できるようになる"}`,
    rules: isRollback ? [{ rule: "whole-rollback-end" }] : [],
    focus: { sessions: [trace.session] },
  });
}

/** Records where the next statement begins. */
export function endStatement(trace: Trace): void {
  const { next } = trace.transaction;
  trace.setTransaction({ savepoint: next });
  trace.show({
    text: `次のステートメントの開始時点として、番号 ${next} を記録する`,
    note: "この後にステートメントだけを戻すと、この番号まで戻して止まる",
    rules: [{ rule: "record-savepoint" }],
    focus: { sessions: [trace.session] },
  });
}

export function commit(trace: Trace): void {
  const { id, next, savepoint } = trace.transaction;
  const hasWritten = hasUndoLog(trace);
  if (next > savepoint) endStatement(trace);
  finish(trace, false);
  trace.end(
    hasWritten
      ? `トランザクション ${id} の変更が確定した。ロールバックでは、もう戻せない`
      : `トランザクション ${id} が終わった。変えた行は無い`,
  );
}
