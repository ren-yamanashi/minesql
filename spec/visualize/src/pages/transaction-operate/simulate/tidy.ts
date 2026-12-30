import { idle } from "../server";
import { inFlow, type StepInput } from "./leave";
import type { Trace } from "./trace";

export function disposeInsertUndo(trace: Trace, { name, ending, rules }: StepInput): void {
  const { hasInsertLog } = trace.of(name);
  trace.show({
    path: inFlow(ending, "dispose-insert-undo"),
    text: hasInsertLog ? undefined : "片付ける挿入 undo ログは無い",
    note: hasInsertLog ? "挿入した行の前のバージョンを読む Read View は無いので、パージを待たない" : undefined,
    rules,
    focus: { names: [name], endings: [name] },
  });
}

/** The redo log up to the LSN of the commit gets to the disk. A rollback does this before the state goes back. */
export function syncRedo(trace: Trace, { name, ending, rules }: StepInput): void {
  const isCommit = ending.kind === "commit";
  trace.show({
    path: isCommit ? inFlow(ending, "sync-redo") : [],
    text: isCommit ? undefined : "redo ログを同期する",
    note: isCommit
      ? "redo ログがディスクに届き、コミットが永続になる"
      : "コミットと違い、状態を未開始に戻す前に同期する",
    rules: [
      ...rules,
      ...(isCommit ? [{ rule: "sync-after-release" }, { rule: "durable-commit" }] : [{ rule: "whole-rollback-sync" }]),
    ],
    focus: { endings: [name] },
  });
}

export function backToNotStarted(trace: Trace, { name, ending, rules }: StepInput): void {
  const { id } = trace.of(name);
  trace.set(name, { ...idle, ending });
  const isInFlow = ending.kind === "commit" && ending.row === undefined;
  trace.show({
    path: isInFlow ? inFlow(ending, "back-to-not-started") : [],
    text: isInFlow ? undefined : "状態を未開始に戻す",
    note: id === 0 ? "次のトランザクションに使い直す" : `ID を ${id} から 0 に戻し、次のトランザクションに使い直す`,
    rules: [
      ...rules,
      { rule: "reuse" },
      ...(ending.kind === "rollback" && ending.row === undefined ? [{ rule: "whole-rollback-sync" }] : []),
    ],
    focus: { names: [name], endings: [name] },
  });
}
