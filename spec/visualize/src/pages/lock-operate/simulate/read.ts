import type { RuleRef } from "../../operate/model-text";
import type { Request } from "../lock-table";
import type { Name } from "../scale";
import { atOrAfter, keyText, type Kind, lockName, nextOf, recordOf, type Statement, SUPREMUM } from "../server";
import { grantOn } from "./grant";
import { type Answer, convertImplicit, giveBack, requestLock } from "./request";
import type { Trace } from "./trace";
import { pause } from "./wait";

type Search = Exclude<Statement, { kind: "insert" }>;

const modeOf = (statement: Search): "S" | "X" => (statement.kind === "read" ? statement.mode : "X");

/** The row of the locks by statement, which says what the search takes on the records it reads. */
function statementRow(statement: Search): string {
  if (statement.kind !== "read") return "rows.4";
  return statement.mode === "S" ? "rows.2" : "rows.3";
}

/** Reads the records of a statement one after another, each after taking a lock on it. */
class Scan {
  private isFirst = true;

  constructor(
    private readonly trace: Trace,
    private readonly owner: Name,
    private readonly statement: Search,
    /** The record whose lock the statement waited for, when it goes on after the wait. */
    private readonly waitedFor?: number,
  ) {}

  get isCommitted(): boolean {
    return this.trace.of(this.owner).level === "READ COMMITTED";
  }

  request(kind: Kind): Request {
    return { owner: this.owner, mode: modeOf(this.statement), kind };
  }

  /** Takes the lock of the kind, or in READ COMMITTED the record lock. `part` is the row that says the kind. */
  lock(key: number, kind: Kind, part: string): Answer {
    const statement = { rule: "locks-by-statement", part: statementRow(this.statement) };
    const chosen: RuleRef[] = this.isCommitted
      ? [{ rule: "read-committed-record-only" }, statement]
      : [{ rule: "read-lock-kind", part }, ...(part === "otherwise" ? [statement] : [])];
    const held = key === SUPREMUM ? [] : convertImplicit(this.trace, key);
    const because = [...held, ...(this.isFirst ? [{ rule: "read-lock-mode" }] : []), ...chosen];
    this.isFirst = false;
    return requestLock(this.trace, { request: this.request(this.isCommitted ? "record" : kind), key, because });
  }

  /** Gives back the lock of a record that is not returned, if this search has taken it without a wait. */
  release(key: number, answer: Answer, rule: string): void {
    const request = this.request("record");
    const reason =
      rule === "rc-release-unmatched"
        ? "範囲の終わりを越えているので、WHERE に合わない"
        : "削除マークつきなので、サーバーに返さない";
    if (answer !== "taken") {
      // A lock that is there and was not waited for is from an earlier statement
      if (key !== this.waitedFor) return;
      this.trace.show({
        text: `${keyText(key)} の ${lockName(request)}を、解放せずに残す`,
        note: `${reason}。待ってから得た行ロックなので、その場では解放しない`,
        rules: [{ rule: "rc-keep-waited" }],
        focus: { keys: [key], names: [this.owner] },
      });
      return;
    }
    giveBack(this.trace, request, key);
    this.trace.show({
      text: `${keyText(key)} の ${lockName(request)}を、その場で解放する`,
      note: reason,
      rules: [{ rule }],
      focus: { keys: [key], names: [this.owner] },
    });
    grantOn(this.trace, key, this.owner);
  }

  /** Says that the search stops at the record without a lock on it. */
  stop(key: number, note: string, rules: RuleRef[]): void {
    this.trace.show({
      text: `${keyText(key)} に、ロックを取らずに止まる`,
      note,
      rules,
      focus: { keys: [key], names: [this.owner] },
    });
  }
}

/** What a search has read, or nothing while it waits. */
type Read = readonly number[] | undefined;

/** Looks for the one record of the key. */
function searchKey(trace: Trace, scan: Scan, wanted: number, at: number): Read | "waiting" {
  const key = atOrAfter(trace.server, at);
  if (key === wanted) {
    const isDeleted = recordOf(trace.server, key)?.isDeleted === true;
    const answer = scan.lock(key, isDeleted ? "next-key" : "record", isDeleted ? "rows.2" : "rows.1");
    if (answer === "waiting") return "waiting";
    if (!isDeleted) return [key];
    if (scan.isCommitted) scan.release(key, answer, "rc-release-delete-marked");
    return [];
  }
  if (scan.isCommitted) {
    scan.stop(key, `キー ${wanted} のレコードは無い`, [
      key === SUPREMUM ? { rule: "read-committed-record-only" } : { rule: "read-lock-kind", part: "rows.4" },
    ]);
  } else if (key === SUPREMUM) {
    scan.lock(key, "next-key", "rows.8");
  } else {
    scan.lock(key, "gap", "rows.4");
  }
  return [];
}

type Range = { from: number; to: number; at: number; returned: readonly number[] };

/** Reads the range upward. It stops for a wait with the record to go on from and with what it has read. */
function readRange(
  trace: Trace,
  scan: Scan,
  { from, to, at, returned }: Range,
): { read: number[]; isWaiting: boolean } {
  const read = [...returned];
  for (let key = atOrAfter(trace.server, at); ; key = nextOf(trace.server, key)) {
    if (key === SUPREMUM) {
      if (scan.isCommitted) scan.stop(key, "ページの終わりに達した", [{ rule: "read-committed-record-only" }]);
      else scan.lock(key, "next-key", "rows.8");
      return { read, isWaiting: false };
    }
    if (key > to) {
      const answer = scan.lock(key, "gap", "rows.5");
      if (answer === "waiting") return { read, isWaiting: true };
      if (scan.isCommitted) scan.release(key, answer, "rc-release-unmatched");
      return { read, isWaiting: false };
    }
    const answer = key === from ? scan.lock(key, "record", "rows.3") : scan.lock(key, "next-key", "otherwise");
    if (answer === "waiting") return { read, isWaiting: true };
    const isDeleted = recordOf(trace.server, key)?.isDeleted === true;
    if (!isDeleted) read.push(key);
    else if (scan.isCommitted) scan.release(key, answer, "rc-release-delete-marked");
    if (key === to && !scan.isCommitted) {
      const next = nextOf(trace.server, key);
      scan.stop(next, `範囲の終わりと同じキー ${to} のレコードを、既に読んでいる`, [
        { rule: "read-lock-kind", part: "rows.5" },
      ]);
      return { read, isWaiting: false };
    }
  }
}

/** Runs the search of the statement from the key, and gives the records it returns unless it has to wait. */
export function search(
  trace: Trace,
  owner: Name,
  statement: Search,
  start?: { at: number; returned: readonly number[] },
): Read {
  const scan = new Scan(trace, owner, statement, start?.at);
  const from = statement.kind === "read" ? statement.from : statement.key;
  const to = statement.kind === "read" ? statement.to : statement.key;
  const { at, returned } = start ?? { at: from, returned: [] };
  if (from === to) {
    const read = searchKey(trace, scan, from, at);
    if (read !== "waiting") return read;
    pause(trace, owner, statement);
    return undefined;
  }
  const { read, isWaiting } = readRange(trace, scan, { from, to, at, returned });
  if (!isWaiting) return read;
  pause(trace, owner, statement, read);
  return undefined;
}
