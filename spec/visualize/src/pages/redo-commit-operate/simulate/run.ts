import { type Crash, type Log, survivingLsn, type Transaction, transactionOf, type TransactionState } from "../log";
import type { Load, TransactionId } from "../scale";
import { copyChange, reserveChange, stopBeforeCopy } from "./change";
import { commit } from "./commit";
import { flush, write } from "./threads";
import { type Frame, Trace } from "./trace";

type TransactionOperation =
  | { kind: "change" | "reserve" | "copy"; by: TransactionId }
  // Without a load, the commit takes the first of those that the reader chooses from
  | { kind: "commit"; by: TransactionId; load?: Load };
export type Operation = TransactionOperation | { kind: "write" } | { kind: "flush" } | { kind: "crash"; what: Crash };

/** What the operation is called where "〜ときの処理" follows. */
export function operationText(operation: Operation): string {
  switch (operation.kind) {
    case "change":
      return `トランザクション ${operation.by} がページを変更する`;
    case "reserve":
      return `トランザクション ${operation.by} がページを変更し、コピーする前で止まる`;
    case "copy":
      return `トランザクション ${operation.by} が続きをコピーする`;
    case "commit":
      return `トランザクション ${operation.by} がコミットする`;
    case "write":
      return "書き込みのスレッドが進む";
    case "flush":
      return "同期のスレッドが進む";
    case "crash":
      return operation.what === "server" ? "サーバーだけがクラッシュした" : "OS ごとクラッシュした";
  }
}

const STATES: Record<TransactionOperation["kind"], readonly TransactionState[]> = {
  change: ["idle", "active", "committed"],
  reserve: ["idle", "active", "committed"],
  copy: ["copying"],
  commit: ["active"],
};

/** Whether the redo log is in a state that the operation can start from. */
export function canRun(log: Log, operation: Operation): boolean {
  if (log.crash !== undefined) return false;
  return !("by" in operation) || STATES[operation.kind].includes(transactionOf(log, operation.by).state);
}

/** What the crash recovery makes of the transaction, or nothing when it changed nothing. */
function fateOf(log: Log, what: Crash, { id, state, commitLsn = 0 }: Transaction): string | undefined {
  const name = `トランザクション ${id}`;
  if (state === "idle") return undefined;
  if (state === "committed") return `${name} は、コミットの完了を返しているので、必ず残る`;
  if (state !== "waiting") return `${name} の進行中の変更は、コミットしていないので取り消される`;
  if (commitLsn <= survivingLsn(log, what))
    return `${name} は、コミットの mini-transaction の redo ログが残るので、完了を返す前でもコミット済みになる`;
  // The OS may have written a part of its buffer to the disk by itself
  if (commitLsn <= log.written)
    return `${name} は、コミットの mini-transaction の redo ログが同期の前なので、残るとは限らない`;
  return `${name} は、コミットの mini-transaction の redo ログが失われるので取り消される`;
}

function crash(trace: Trace, what: Crash): void {
  const surviving = survivingLsn(trace.log, what);
  const { transactions } = trace.log;
  const fates = transactions.flatMap((one) => fateOf(trace.log, what, one) ?? []);
  trace.log = { ...trace.log, crash: what };
  trace.show({
    text: `redo ログは、LSN ${surviving} まで${what === "server" ? "" : "は必ず"}残る`,
    note:
      what === "server"
        ? "ログバッファはサーバーのメモリにあるので失われる。OS のバッファに書いた分は、OS が動き続けるので残る"
        : "ログバッファも OS のバッファもメモリにあるので失われる。必ず残ると言えるのは、ディスクに同期した分だけになる",
    rules: [{ rule: "commit-waits-sync" }],
    focus: { parts: [what === "server" ? "os-buffer" : "disk"] },
    result: fates.length === 0 ? "変更したトランザクションは無い" : fates.join("。"),
  });
}

/** The frames of the operation on the redo log. The state it leaves is that of the last frame. */
export function run(log: Log, operation: Operation): Frame[] {
  if (!canRun(log, operation)) return [];
  const trace = new Trace(log);
  switch (operation.kind) {
    case "change":
      reserveChange(trace, operation.by);
      copyChange(trace, operation.by);
      break;
    case "reserve":
      reserveChange(trace, operation.by);
      stopBeforeCopy(trace, operation.by);
      break;
    case "copy":
      copyChange(trace, operation.by);
      break;
    case "commit":
      commit(trace, operation.by, operation.load);
      break;
    case "write":
      write(trace);
      break;
    case "flush":
      flush(trace);
      break;
    case "crash":
      crash(trace, operation.what);
  }
  return trace.frames;
}

/** The redo log that a list of operations leaves. */
export const after = (log: Log, operations: readonly Operation[]): Log =>
  operations.reduce((now, operation) => run(now, operation).at(-1)?.log ?? now, log);
