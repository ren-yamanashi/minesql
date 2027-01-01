import type { RuleRef } from "../../operate/model-text";
import type { Name } from "../scale";
import type { Ending, EndStep, Transaction } from "../server";
import {
  closeView,
  commitMiniTransaction,
  leaveIds,
  leaveTable,
  leaveTableAndNumbers,
  releaseLocks,
  type StepInput,
  writeUndoState,
} from "./leave";
import { undoTo } from "./rollback";
import { enterBegin } from "./start";
import { backToNotStarted, disposeInsertUndo, syncRedo } from "./tidy";
import type { Trace } from "./trace";

/** The steps of the flow of the commit up to the ones whose order a rollback changes. */
const WRITTEN: readonly EndStep[] = [
  "write-undo-state",
  "commit-mini-transaction",
  "leave-ids",
  "leave-table-and-numbers",
  "release-locks",
  "dispose-insert-undo",
];

/** The steps of the end of a transaction without an undo log, by the row of `commit-without-write-order`. */
const UNWRITTEN: Record<string, readonly EndStep[]> = {
  "rows.1": ["release-locks", "close-view", "back-to-not-started"],
  "rows.2": ["leave-ids", "close-view", "leave-table", "release-locks", "back-to-not-started"],
  "rows.3": ["close-view", "back-to-not-started"],
};

function rowOf({ id, isAutocommitRead }: Transaction): string {
  if (isAutocommitRead) return "rows.3";
  return id === 0 ? "rows.1" : "rows.2";
}

/** Lines up the steps of the end of the transaction, with none of them done. */
export function beginEnd(trace: Trace, name: Name, kind: Ending["kind"]): Ending {
  const transaction = trace.of(name);
  const row = transaction.hasInsertLog || transaction.hasUpdateLog ? undefined : rowOf(transaction);
  const last: EndStep[] =
    kind === "commit" ? ["back-to-not-started", "sync-redo"] : ["sync-redo", "back-to-not-started"];
  const steps = row === undefined ? [...WRITTEN, ...last] : UNWRITTEN[row];
  const ending: Ending = { kind, row, steps: kind === "commit" ? steps : ["undo", ...steps], done: 0 };
  trace.set(name, { ending, statement: undefined });
  return ending;
}

const work: Record<EndStep, (trace: Trace, input: StepInput) => void> = {
  undo: (trace, { name }) => undoTo(trace, name, 0),
  "write-undo-state": writeUndoState,
  "commit-mini-transaction": commitMiniTransaction,
  "leave-ids": leaveIds,
  "close-view": closeView,
  "leave-table": leaveTable,
  "leave-table-and-numbers": leaveTableAndNumbers,
  "release-locks": releaseLocks,
  "dispose-insert-undo": disposeInsertUndo,
  "sync-redo": syncRedo,
  "back-to-not-started": backToNotStarted,
};

/** Goes one step on with the end of the transaction, which begins here when it has not yet. */
export function advanceEnd(trace: Trace, name: Name, kind: Ending["kind"]): void {
  const { ending: begun } = trace.of(name);
  const ending = begun ?? beginEnd(trace, name, kind);
  const { row, steps, done } = ending;
  const isFirstOfCommit = done === steps.lastIndexOf("undo") + 1;
  const rules: RuleRef[] = [
    ...(kind === "rollback" && isFirstOfCommit ? [{ rule: "whole-rollback-end" }] : []),
    ...(row !== undefined && isFirstOfCommit ? [{ rule: "commit-without-write" }] : []),
    ...(row === undefined ? [] : [{ rule: "commit-without-write-order", part: row }]),
  ];
  const now = { ...ending, done: done + 1 };
  // The frame of a step shows it as done
  trace.set(name, { ending: now });
  work[steps[done]](trace, { name, ending: now, rules });
  if (now.done === steps.length && now.begin !== undefined) {
    enterBegin(trace, name, now.begin);
    return;
  }
  const called = kind === "commit" ? "コミット" : "ロールバック";
  trace.end(
    now.done === steps.length
      ? `${name} の${called}が終わった`
      : `${name} の${called}は、${steps.length} ステップのうち ${now.done} ステップまで進んだ`,
  );
}
