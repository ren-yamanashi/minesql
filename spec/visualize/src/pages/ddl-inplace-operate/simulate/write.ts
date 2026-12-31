import type { RuleRef } from "../../operate/model-text";
import {
  byEntry,
  type Entry,
  entryText,
  INDEX_STATES,
  type IndexRecord,
  isSameEntry,
  isUnique,
  type LogKind,
} from "../server";
import { writeRecord } from "./row-log";
import type { Trace } from "./trace";

/** A change of the index that the change of a row calls for. A rollback takes an entry away, and a DML only marks it. */
export type EntryChange = { kind: LogKind; entry: Entry; by: number; isRollback?: boolean };

/** Puts the entry in, or takes the delete mark off the one that is there. */
export const withEntry = (entries: readonly Entry[], { value, key }: Entry): Entry[] =>
  [...entries.filter((one) => !isSameEntry(one, { value, key })), { value, key }].toSorted(byEntry);

export const withoutEntry = (entries: readonly Entry[], entry: Entry): Entry[] =>
  entries.filter((one) => !isSameEntry(one, entry));

/** The entry of another row that has the value already. */
export const takenBy = (entries: readonly Entry[], { value, key }: Entry): Entry | undefined =>
  entries.find((one) => !one.isDeleted && one.value === value && one.key !== key);

/** An index that is not finished has the mark once its row log has reached the limit, or once its creation has failed. */
const SKIPPED: RuleRef = { rule: "skip-corrupted-index" };

/** Marks the unique index, which does not take the entry. The change of the row goes on without an error. */
function markTaken(trace: Trace, { entry, isRollback }: EntryChange, taken: Entry, rule: RuleRef): void {
  trace.setIndex({ isCorrupted: true, markedBy: isRollback ? "ロールバック" : "DML" });
  trace.show({
    text: "一意のキーが重なり、インデックスに破損の印を付ける",
    note: `エントリー ${entryText(taken)} が既にあるので、エントリー ${entryText(entry)} を入れない。${isRollback ? "ロールバックは" : "DML は"}エラーにならず、DDL がコミットの段で失敗する`,
    rules: [rule, { rule: "mark-duplicate-key" }],
    focus: { entries: [taken] },
  });
}

function writeToTree(trace: Trace, change: EntryChange, rule: RuleRef): void {
  const { kind, entry, isRollback = false } = change;
  const { entries, isCorrupted } = trace.index;
  if (isCorrupted) {
    trace.show({
      text: "作ったインデックスの B+Tree には書かない",
      note: "インデックスに破損の印が付いている",
      rules: [SKIPPED],
    });
    return;
  }
  const taken = kind === "挿入" && isUnique(trace.server.statement) ? takenBy(entries, entry) : undefined;
  if (taken !== undefined) {
    markTaken(trace, change, taken, rule);
    return;
  }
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

function writeToRowLog(trace: Trace, { kind, entry, by }: EntryChange, rule: RuleRef): void {
  if (trace.index.isCorrupted) {
    trace.show({
      text: "作るインデックスへの変更を、どこにも書かない",
      note: "行ログが上限に達したので、このインデックスは完成しない",
      rules: [rule, { rule: "row-log-limit" }, SKIPPED],
    });
    return;
  }
  const isInsert = kind === "挿入";
  const { value, key } = entry;
  const record: IndexRecord = isInsert ? { kind, value, key, by } : { kind, value, key };
  writeRecord(trace, record, {
    note: `B+Tree に書かず、エントリー ${entryText(entry)} の${kind}を行ログに書く`,
    rules: [rule, { rule: "row-log-of-index" }, { rule: "row-log-records", part: `rows.${isInsert ? 4 : 5}` }],
  });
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
      note: `インデックスの作成の状態は、${index.state}。破損の印も付いている`,
      rules: [rule, SKIPPED],
    });
  }
}
