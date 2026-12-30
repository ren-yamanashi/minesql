import type { RuleRef } from "../../operate/model-text";
import { addLock, clearBit, placeRules } from "../lock-table";
import type { Name } from "../scale";
import { keyText, type Kind, nextOf, queueOf, type RowLock, SUPREMUM } from "../server";
import type { Trace } from "./trace";

/** The rows of the rule that says which locks of the next record an inserted record inherits. */
const INSERT_ROWS: Record<Kind, string> = {
  gap: "rows.1",
  "next-key": "rows.2",
  "insert-intention": "rows.3",
  record: "otherwise",
};

/** What moved to another record, for the step that shows it. */
export type Inherited = { notes: string[]; rules: RuleRef[] };

const ownersText = (locks: readonly RowLock[]): string => [...new Set(locks.map(({ owner }) => owner))].join("、");

/** Gives the record the locks as gap locks, in the order given. Gives the rules of their order and places. */
function inherit(trace: Trace, inherited: readonly RowLock[], key: number): RuleRef[] {
  const before = trace.server;
  for (const { owner, mode } of inherited) {
    trace.server = addLock(trace.server, { owner, mode, kind: "gap" }, key);
  }
  return [...(inherited.length > 1 ? [{ rule: "inherit-order" }] : []), ...placeRules(before, trace.server)];
}

/** Has the inserted record protect the gap before it as the next record does. */
export function inheritOnInsert(trace: Trace, key: number): Inherited {
  const next = nextOf(trace.server, key);
  const locks = queueOf(trace.server, next);
  const inherited = locks.filter(({ kind }) => kind === "gap" || kind === "next-key");
  const places = inherit(trace, inherited, key);
  if (inherited.length === 0) return { notes: [], rules: [] };
  return {
    notes: [`${keyText(next)} にある ${ownersText(inherited)} の行ロックを、ギャップロックとして受け継ぐ`],
    rules: [
      { rule: "inherit-on-insert" },
      ...locks.map(({ kind }) => ({ rule: "inherit-on-insert-kinds", part: INSERT_ROWS[kind] })),
      ...places,
    ],
  };
}

/** Takes the record out of the page. The next record inherits its locks, and the waits for them end. */
export function removeRecord(trace: Trace, key: number): Inherited & { ended: Name[] } {
  const next = nextOf(trace.server, key);
  const locks = queueOf(trace.server, key);
  const isKept = ({ owner }: RowLock): boolean => {
    const transaction = trace.server.transactions[owner];
    return transaction?.level === "REPEATABLE READ" || transaction?.isChecking === true;
  };
  const inherited = locks.filter((lock) => lock.kind !== "insert-intention" && isKept(lock));
  const places = inherit(trace, inherited, next);
  const ended = locks.filter(({ isWaiting }) => isWaiting).map(({ owner }) => owner);
  for (const name of ended) trace.set(name, { wait: undefined });
  trace.server = {
    ...clearBit(trace.server, key, () => true),
    records: trace.server.records.filter((record) => record.key !== key),
    modified: trace.server.modified + 1,
  };

  const isCommitted = ({ owner }: RowLock): boolean => trace.server.transactions[owner]?.level === "READ COMMITTED";
  const lost = locks.filter((lock) => lock.kind !== "insert-intention" && !isKept(lock));
  const has = (isMeant: (lock: RowLock) => boolean, ...rules: RuleRef[]): RuleRef[] =>
    locks.some(isMeant) ? rules : [];
  return {
    ended,
    notes: [
      ...(inherited.length === 0
        ? []
        : [
            next === SUPREMUM
              ? `${ownersText(inherited)} の行ロックは、${keyText(next)} がギャップロックとして受け継ぎ、ネクストキーロックとして持つ`
              : `${ownersText(inherited)} の行ロックは、${keyText(next)} がギャップロックとして受け継ぐ`,
          ]),
      ...(lost.length === 0 ? [] : [`READ COMMITTED の ${ownersText(lost)} の行ロックは、受け継がない`]),
      ...(ended.length === 0 ? [] : [`${ended.join("、")} の待ちは、エラーにならずに終わる`]),
    ],
    rules: [
      ...(inherited.length === 0 ? [] : [{ rule: "inherit-on-remove" }]),
      ...(inherited.length === 0 || next !== SUPREMUM ? [] : [{ rule: "supremum-next-key" }]),
      ...has(({ kind }) => kind === "insert-intention", { rule: "inherit-on-remove-kinds", part: "rows.1" }),
      ...(inherited.some(({ isWaiting }) => isWaiting) ? [{ rule: "inherit-on-remove-kinds", part: "rows.2" }] : []),
      ...has((lock) => lock.kind !== "insert-intention" && isCommitted(lock), { rule: "read-committed-inherit" }),
      ...(inherited.some(isCommitted) ? [{ rule: "constraint-check-mark" }] : []),
      ...(ended.length === 0 ? [] : [{ rule: "wait-ends-on-remove" }]),
      ...places,
    ],
  };
}
