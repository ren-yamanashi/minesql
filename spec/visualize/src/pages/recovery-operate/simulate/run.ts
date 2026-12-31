import { CHANGES, type TransactionId } from "../scale";
import {
  dirtyPages,
  type Fate,
  type ForceLevel,
  inState,
  type PageId,
  pageThen,
  type RowId,
  ROWS,
  rowOf,
  runsBackground,
  type Server,
  type Setting,
  type Stop,
  transactionOf,
  undoOf,
} from "../server";
import { change, commit, syncRedo } from "./change";
import { nextRestored, rollBack } from "./rollback";
import { startUp } from "./start";
import { crash, crashInWrite, shutdown } from "./stop";
import { type Frame, Trace } from "./trace";
import { checkpointCandidate, writeCheckpoint, writePage } from "./write";

export type Operation =
  | { kind: "change"; by: TransactionId; row: RowId }
  | { kind: "commit"; by: TransactionId }
  | { kind: "sync"; upTo: "all" | "one" }
  | { kind: "write" | "crash-in-write"; page: PageId }
  | { kind: "checkpoint" | "crash" | "rollback" }
  | { kind: "start"; force: ForceLevel; isReadOnly: boolean }
  | { kind: "shutdown"; setting: Setting };

/** What the operation is called where "〜ときの処理" follows. */
export function operationText(operation: Operation): string {
  switch (operation.kind) {
    case "change":
      return `トランザクション ${operation.by} が行 ${operation.row} を変更する`;
    case "commit":
      return `トランザクション ${operation.by} がコミットする`;
    case "sync":
      return operation.upTo === "all" ? "redo ログを同期する" : "redo ログを、レコード 1 つ分だけ同期する";
    case "write":
      return pageThen(operation.page, "を書き出す");
    case "crash-in-write":
      return pageThen(operation.page, "の書き出しの途中でクラッシュした");
    case "checkpoint":
      return "チェックポイントを書く";
    case "crash":
      return "クラッシュした";
    case "shutdown":
      return `設定 ${operation.setting} で正常終了する`;
    case "start": {
      const level = operation.force === 0 ? undefined : `リカバリを強制する段階 ${operation.force}`;
      if (!operation.isReadOnly) return level === undefined ? "起動する" : `${level} で起動する`;
      return `${level === undefined ? "" : `${level}、`}読み取り専用で起動する`;
    }
    case "rollback":
      return "バックグラウンドでトランザクションを 1 つ戻す";
  }
}

/** Whether another transaction, which is not over yet, changed the row last. */
function isLocked(server: Server, by: TransactionId, row: RowId): boolean {
  const { by: holder } = rowOf(server, row);
  return holder !== undefined && holder !== by && undoOf(server, holder).state === "active";
}

/** Whether the server is in a state that the operation can start from. */
export function canRun(server: Server, operation: Operation): boolean {
  const { disk, memory } = server;
  if (memory === undefined) return operation.kind === "start";
  switch (operation.kind) {
    case "change": {
      const { state } = transactionOf(memory, operation.by);
      const isOpen = state === "idle" || state === "active";
      const isLeft = undoOf(server, operation.by).records.length < CHANGES;
      // A read-only server turns the change down before it reads the row, and a server that did not look at the
      // undo logs knows no transaction that holds the row
      const isHeld = !memory.isReadOnly && memory.force < 5 && isLocked(server, operation.by, operation.row);
      return isOpen && isLeft && !isHeld;
    }
    case "commit":
      return transactionOf(memory, operation.by).state === "active";
    case "sync":
      return memory.log.length > 0;
    case "write":
    case "crash-in-write":
      return dirtyPages(memory).includes(operation.page);
    case "checkpoint":
      return !memory.isReadOnly && checkpointCandidate({ disk, memory }) > disk.checkpoint;
    case "rollback":
      return runsBackground(memory) && inState(memory, "restored").length > 0;
    case "shutdown":
      return memory.force === 0 && !memory.isReadOnly;
    case "start":
      return false;
    default:
      return true;
  }
}

/** What became of the transactions that were not over, or were over by a commit, when the server stopped. */
function fatesOf({ transactions }: Stop, server: Server): Fate[] {
  return transactions.flatMap(({ id, state }): Fate[] => {
    if (state === "idle") return [];
    const now = undoOf(server, id).state;
    if (now === "active") return [{ id, is: "undone" }];
    if (now === "unused") return [{ id, is: "lost" }];
    return state === "rolled-back" || state === "ended" ? [] : [{ id, is: "remains" }];
  });
}

/** The name of the button that carries out the rollback. */
export const ROLLBACK_NAME = "バックグラウンドで 1 つ戻す";

/** Says what remains and what is gone, with the values that the changes left in the rows, and how to go on. */
export function fateText(server: Server): string {
  const { fates = [], memory } = server;
  const isLeft = (id: TransactionId) => memory !== undefined && transactionOf(memory, id).state === "restored";
  const isKept = (id: TransactionId) =>
    memory !== undefined && !runsBackground(memory) && undoOf(server, id).state === "active";
  const texts = fates.map(({ id, is }) => {
    const name = `トランザクション ${id} の変更は`;
    if (is === "lost") return `${name}、redo ログがディスクに届いていなかったので消えた`;
    if (is === "undone" && isKept(id)) return `${name}、コミットが済んでいないが、この起動では戻さない`;
    if (is === "undone") return isLeft(id) ? `${name}、これから戻す` : `${name}、コミットが済んでいなかったので戻した`;
    const rows = ROWS.filter((row) => rowOf(server, row).by === id).map(
      (row) => `行 ${row} は ${rowOf(server, row).value}`,
    );
    return `${name}残った${rows.length === 0 ? "" : ` (${rows.join("、")})`}`;
  });
  if (fates.some(({ id }) => isLeft(id) && !isKept(id))) texts.push(`次に「${ROLLBACK_NAME}」を押すと戻る`);
  return texts.length === 0 ? "止まる前のとおりの行が見える" : texts.join("。");
}

type Start = Extract<Operation, { kind: "start" }>;

function start({ disk, stop }: Server, { force, isReadOnly }: Start): { trace: Trace; result: string } {
  const trace = startUp(disk, force, isReadOnly);
  if (trace.server.memory === undefined) {
    trace.server = { ...trace.server, stop };
    return { trace, result: "クラッシュリカバリが要るので、読み取り専用では起動しない" };
  }
  // A startup that does not look at the undo logs learns nothing of the transactions, so the stop before it stays
  if (force >= 5) trace.server = { ...trace.server, stop };
  if (force === 6)
    return { trace, result: "redo ログを適用していないので、行は、データファイルのページにあるとおりに見える" };
  trace.server = { ...trace.server, fates: stop && fatesOf(stop, trace.server) };
  return { trace, result: fateText(trace.server) };
}

function rollBackNext(trace: Trace): string {
  const id = nextRestored(trace);
  if (id !== undefined) rollBack(trace, id);
  return fateText(trace.server);
}

function carryOut(trace: Trace, operation: Exclude<Operation, { kind: "start" }>): string {
  switch (operation.kind) {
    case "change":
      return change(trace, operation.by, operation.row);
    case "commit":
      return commit(trace, operation.by);
    case "sync":
      return syncRedo(trace, operation.upTo);
    case "write":
      return writePage(trace, operation.page);
    case "crash-in-write":
      return crashInWrite(trace, operation.page);
    case "checkpoint":
      return writeCheckpoint(trace);
    case "crash":
      return crash(trace);
    case "shutdown":
      return shutdown(trace, operation.setting);
    default:
      return rollBackNext(trace);
  }
}

/** The frames of the operation on the server. The state it leaves is that of the last frame. */
export function run(server: Server, operation: Operation): Frame[] {
  if (!canRun(server, operation)) return [];
  let trace = new Trace(server);
  let result: string;
  if (operation.kind === "start") ({ trace, result } = start(server, operation));
  else result = carryOut(trace, operation);
  const { frames } = trace;
  return frames.map((frame, at) => (at === frames.length - 1 ? { ...frame, server: trace.server, result } : frame));
}

/** The frames of the operations in a row, of which only the last frame has a result. */
export function runAll(server: Server, operations: readonly Operation[]): Frame[] {
  const frames: Frame[] = [];
  for (const operation of operations) frames.push(...run(frames.at(-1)?.server ?? server, operation));
  return frames.map((frame, at) => (at === frames.length - 1 ? frame : { ...frame, result: undefined }));
}

/** The server that a list of operations leaves. */
export const after = (server: Server, operations: readonly Operation[]): Server =>
  operations.reduce((now, operation) => run(now, operation).at(-1)?.server ?? now, server);
