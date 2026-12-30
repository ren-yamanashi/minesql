import type { RuleRef } from "../../operate/model-text";
import { visits } from "../../operate/simulate/trace";
import { BLOCK, LIMIT } from "../scale";
import { byEntry, type Entry, entryText, INDEX_STATES, isSameEntry, type LogKind, type RowLogRecord } from "../server";
import type { Trace } from "./trace";

/** A change of the index that the change of a row calls for. A rollback takes an entry away, and a DML only marks it. */
export type EntryChange = { kind: LogKind; entry: Entry; by: number; isRollback?: boolean };

/** Puts the entry in, or takes the delete mark off the one that is there. */
export const withEntry = (entries: readonly Entry[], { value, key }: Entry): Entry[] =>
  [...entries.filter((one) => !isSameEntry(one, { value, key })), { value, key }].toSorted(byEntry);

export const withoutEntry = (entries: readonly Entry[], entry: Entry): Entry[] =>
  entries.filter((one) => !isSameEntry(one, entry));

function writeToTree(trace: Trace, { kind, entry, isRollback = false }: EntryChange, rule: RuleRef): void {
  const { entries } = trace.index;
  const isMark = kind === "削除" && !isRollback;
  const others = withoutEntry(entries, entry);
  if (kind === "挿入") trace.setIndex({ entries: withEntry(entries, entry) });
  else trace.setIndex({ entries: isMark ? [...others, { ...entry, isDeleted: true }].toSorted(byEntry) : others });
  const does = kind === "挿入" ? "を入れる" : isMark ? "に、削除マークを付ける" : "を消す";
  trace.show({
    text: "作ったインデックスの B+Tree に書く",
    note: `エントリー ${entryText(entry)} ${does}`,
    rules: [rule],
    focus: { entries: [entry] },
  });
}

/** Moves a full block of the memory to the temporary file, unless the file would reach its limit. */
function spill(trace: Trace): void {
  const { rowLog } = trace;
  const isOver = rowLog.blocks.length + 1 >= LIMIT;
  if (isOver) {
    trace.set({ rowLog: { ...rowLog, memory: [] } });
    trace.setIndex({ isCorrupted: true });
    trace.show({
      text: "行ログの一時ファイルの大きさが、上限に達する",
      note: "作るインデックスに破損の印を付ける。DDL は、行ログを適用しようとしたときに失敗する",
      rules: [{ rule: "row-log-limit" }],
      focus: { parts: ["file"] },
    });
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

function writeToRowLog(trace: Trace, { kind, entry, by }: EntryChange, rule: RuleRef): void {
  if (trace.index.isCorrupted) {
    trace.show({
      text: "作るインデックスへの変更を、どこにも書かない",
      note: "行ログが上限に達したので、このインデックスは完成しない",
      rules: [rule, { rule: "row-log-limit" }],
    });
    return;
  }
  const isInsert = kind === "挿入";
  const { value, key } = entry;
  const record: RowLogRecord = isInsert ? { kind, value, key, by } : { kind, value, key };
  const { rowLog } = trace;
  trace.set({ rowLog: { ...rowLog, memory: [...rowLog.memory, record] } });
  trace.show({
    path: visits("inplace", "write-row-log"),
    note: `B+Tree に書かず、エントリー ${entryText(entry)} の${kind}を行ログに書く`,
    rules: [rule, { rule: "row-log-of-index" }, { rule: "row-log-records", part: `rows.${isInsert ? 4 : 5}` }],
    focus: { parts: ["memory"] },
  });
  if (trace.rowLog.memory.length === BLOCK) spill(trace);
}

/** Writes a change of the index where the state of the index says. */
export function writeEntry(trace: Trace, change: EntryChange): void {
  const { index } = trace.server;
  if (index === undefined) return;
  const rule = { rule: "write-by-index-state", part: `rows.${INDEX_STATES.indexOf(index.state) + 1}` };
  if (index.state === "完了") writeToTree(trace, change, rule);
  else if (index.state === "作成中") writeToRowLog(trace, change, rule);
  else {
    trace.show({
      text: "作るインデックスへの変更を、どこにも書かない",
      note: `インデックスの作成の状態は、${index.state}`,
      rules: [rule],
    });
  }
}
