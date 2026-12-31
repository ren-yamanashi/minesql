import { visits } from "../../operate/simulate/trace";
import { BLOCK, LIMIT } from "../scale";
import type { RowLogRecord } from "../server";
import type { FrameInput, Trace } from "./trace";

/** Keeps the error where the kind of the DDL has it: a mark on the index, or the row log of a rebuild itself. */
function reachLimit(trace: Trace): void {
  const isOfIndex = trace.server.index !== undefined;
  trace.set({ rowLog: { ...trace.rowLog, memory: [], hasError: !isOfIndex } });
  if (isOfIndex) trace.setIndex({ isCorrupted: true });
  // A rebuild that has failed keeps its row log, to which the DML writes, until it is rolled back
  const failure =
    trace.server.next === "roll back"
      ? "既に失敗している"
      : "走査、並びのマージ、一括ロード、行ログの適用のうち、次に行うもので失敗する";
  trace.show({
    text: "行ログの一時ファイルの大きさが、上限に達する",
    note: isOfIndex
      ? "作るインデックスに破損の印を付ける。DDL は、行ログを適用しようとしたときに失敗する"
      : `破損の印は付けず、行ログにエラーを記録する。DDL は、${failure}`,
    rules: [{ rule: "row-log-limit" }, { rule: "row-log-limit-error", part: `rows.${isOfIndex ? 1 : 2}` }],
    focus: { parts: ["file"] },
  });
}

/** Moves a full block of the memory to the temporary file, unless the file would reach its limit. */
function spill(trace: Trace): void {
  const { rowLog } = trace;
  if (rowLog.blocks.length + 1 >= LIMIT) {
    reachLimit(trace);
    return;
  }
  trace.set({ rowLog: { ...rowLog, blocks: [...rowLog.blocks, rowLog.memory], memory: [] } });
  trace.show({
    text: "メモリのブロックを、一時ファイルに書く",
    note: "ブロックがいっぱいになった。次の記録からは、空いたブロックに書く",
    rules: [{ rule: "spill-row-log" }],
    focus: { parts: ["file"] },
  });
}

/** Adds a record to the row log, with what the step says of it. */
export function writeRecord(trace: Trace, record: RowLogRecord, frame: Pick<FrameInput, "note" | "rules">): void {
  const { rowLog } = trace;
  trace.set({ rowLog: { ...rowLog, memory: [...rowLog.memory, record] } });
  trace.show({ path: visits("inplace", "write-row-log"), focus: { parts: ["memory"] }, ...frame });
  if (trace.rowLog.memory.length === BLOCK) spill(trace);
}
