import type { RuleRef } from "../../operate/model-text";
import { visits } from "../../operate/simulate/trace";
import { type Conditions, endsOf, engineCompares, isExact, isPast, type Table } from "../server";
import { nextPlace, placeOf, type Reading, readTree } from "./read";
import { type Call, rulesOfOver, rulesOfReading, rulesOfStoredRow, searchModeOf } from "./read-rules";
import { endText, placeName, readingText, recordText } from "./read-text";
import type { Compared, Focus, Trace } from "./trace";

/** What the storage engine does in one call, before the server sees the answer. */
type Done = { row?: number; read: readonly number[]; rules: RuleRef[]; texts: string[]; focus: Focus[] };

function operationOf(conditions: Conditions, moves: number): string {
  if (moves === 0) return "キーで探す";
  if (isExact(conditions)) return "同じキーの次の行を読む";
  return conditions.isBackward ? "前の行を読む" : "次の行を読む";
}

function returnStoredRow(trace: Trace, conditions: Conditions, call: Call, stored: readonly number[]): Done {
  const [row, ...rest] = stored;
  const isBuffer = trace.opened.buffer !== undefined;
  trace.setOpened(isBuffer ? { buffer: rest } : { rowCache: rest });
  return {
    row,
    read: [],
    rules: rulesOfStoredRow(conditions, call),
    texts: [
      `${placeName(conditions)}に溜めた行を 1 行返す。B+Tree は読まない`,
      "サーバーは、返った行が溜めた行かを知らされない",
    ],
    focus: [isBuffer ? "buffer" : "rowCache"],
  };
}

function endWithoutReading(conditions: Conditions, call: Call): Done {
  return {
    read: [],
    rules: rulesOfOver(conditions, call),
    texts: ["前の呼び出しで範囲の終わりを越えて止まったので、B+Tree を読まずに終わりを返す"],
    // With an index condition the place of the cursor is kept, and the call does not go on from it
    focus: [conditions.hasCondition ? "rangeEnd" : "cursor"],
  };
}

function keep(trace: Trace, { read, cursor, stored, isOver }: Reading, isLocking: boolean): void {
  const { buffer, cursor: before } = trace.opened;
  const { locks } = trace.server.transaction;
  trace.setOpened({
    cursor: read.length === 0 ? before : cursor,
    isOver,
    ...(buffer === undefined ? { rowCache: stored } : { rowCache: [], buffer: stored }),
  });
  if (isLocking) trace.setTransaction({ locks: [...new Set([...locks, ...read])] });
}

function readRows(trace: Trace, conditions: Conditions, table: Table, call: Call): Done {
  const { isLocking } = conditions;
  const { moves, before } = call;
  const isSearch = moves === 0;
  const from = isSearch ? placeOf(conditions, table) : nextPlace(conditions, before);
  const reading = readTree(conditions, table, from, moves);
  if (isSearch) trace.setTransaction({ state: "進行中", hasReadView: !isLocking });
  keep(trace, reading, isLocking);
  const discarded = isSearch ? before.rowCache.length : 0;
  const isStoring = reading.stored.length > 0;
  return {
    row: reading.row,
    read: reading.read,
    rules: rulesOfReading(conditions, call, reading),
    texts: [
      ...(discarded > 0 ? [`前のステートメントが残した ${discarded} 行を 8 行分のキャッシュから捨てる`] : []),
      ...readingText(conditions, table, moves, reading),
    ],
    focus: [
      "cursor",
      ...(isSearch || isLocking ? ["transaction" as const] : []),
      ...(discarded > 0 || (isStoring && before.buffer === undefined) ? ["rowCache" as const] : []),
      ...(isStoring && before.buffer !== undefined ? ["buffer" as const] : []),
    ],
  };
}

function call(trace: Trace, conditions: Conditions, table: Table, moves: number): { asked: Call; done: Done } {
  const before = trace.opened;
  const asked = { operation: operationOf(conditions, moves), moves, before };
  const stored = before.buffer ?? before.rowCache;
  if (moves > 0 && stored.length > 0) return { asked, done: returnStoredRow(trace, conditions, asked, stored) };
  if (moves > 0 && before.isOver) return { asked, done: endWithoutReading(conditions, asked) };
  return { asked, done: readRows(trace, conditions, table, asked) };
}

/** What the server finds as it compares the row with the end of the range, or nothing where it does not compare. */
function compare(conditions: Conditions, table: Table, moves: number, row?: number): Compared | undefined {
  const isLeftToEngine = engineCompares(conditions) && !conditions.isBackward;
  if (row === undefined || isLeftToEngine || (isExact(conditions) && moves > 0)) return undefined;
  return { row, isOutside: isPast(conditions, table.records[row]) };
}

/** What the server does with the row that it receives. */
function comparedText(conditions: Conditions, table: Table, compared?: Compared): string {
  if (compared === undefined)
    return engineCompares(conditions) && !isExact(conditions)
      ? "範囲の終わりはストレージエンジンが比べるので、サーバーは比べない"
      : "サーバーは、受け取った行を範囲の終わりと比べない";
  const { row, isOutside } = compared;
  const { a } = table.records[row];
  const found = isOutside ? "越えているので、次の行を要求しない" : "越えていない";
  const both = "範囲の終わりはストレージエンジンが比べるが、逆順の走査では、サーバーも行を受け取るたびに比べる。";
  return `${engineCompares(conditions) ? both : ""}サーバーが、受け取った行の a = ${a} を範囲の終わり (${endText(conditions)}) と比べる。${found}`;
}

function takenBy(conditions: Conditions, moves: number): string {
  if (moves > 0) return "なし";
  const { low, high } = endsOf(conditions);
  return `a = ${conditions.isBackward ? high : low}、「${searchModeOf(conditions)}」`;
}

/** The calls of the executor for the rows of the range, one step for each. */
export function scan(trace: Trace, conditions: Conditions, table: Table): void {
  for (let moves = 0, isGoingOn = true; isGoingOn; moves += 1) {
    const { asked, done } = call(trace, conditions, table, moves);
    const { row, read, rules, texts, focus } = done;
    const compared = compare(conditions, table, moves, row);
    if (row !== undefined) trace.set({ received: [...trace.server.received, row] });
    if (compared?.isOutside) trace.set({ outside: row });
    isGoingOn = row !== undefined && !compared?.isOutside;
    const end = moves === 0 ? "見つからない" : "終わり";
    const given = row === undefined ? end : `${recordText(table.records[row])} の行`;
    trace.show({
      path: visits("statement", "access", ...(row === undefined ? [] : ["return-row"])),
      text: `${asked.operation}: ${given}${row === undefined ? "を返す" : "が返る"}`,
      note: `${[...texts, ...(row === undefined ? [] : [comparedText(conditions, table, compared)])].join("。")}。`,
      rules,
      request: {
        by: "executor",
        name: asked.operation,
        takes: takenBy(conditions, moves),
        gives: { text: given, isEnd: row === undefined },
      },
      read,
      compared,
      focus: row === undefined ? focus : ["received", ...focus],
    });
  }
}
