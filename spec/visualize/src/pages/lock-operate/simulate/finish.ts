import type { RuleRef } from "../../operate/model-text";
import type { Name } from "../scale";
import { keyText } from "../server";
import { releaseAll } from "./grant";
import { removeRecord } from "./inherit";
import type { Trace } from "./trace";

/** Ends the transaction, whose ID stops being one in progress, and releases its row locks. */
function finish(trace: Trace, name: Name, text: string, because: readonly RuleRef[] = []): void {
  const { id, undo } = trace.of(name);
  const { [name]: _ended, ...transactions } = trace.server.transactions;
  trace.server = { ...trace.server, transactions };
  trace.show({
    text,
    note:
      undo.length === 0
        ? `トランザクション ID ${id} は、進行中でなくなる`
        : `トランザクション ID ${id} は、進行中でなくなる。${name} の暗黙のロックも無くなる`,
    rules: undo.length === 0 ? [...because] : [{ rule: "implicit-clustered" }],
    focus: { names: [name] },
  });
  releaseAll(trace, name);
}

export function commit(trace: Trace, name: Name): void {
  finish(trace, name, `${name} をコミットする`);
  trace.end(`${name} の行ロックは、すべて解放された`);
}

/** Puts back all the rows of the transaction and ends it. The operation can go on with another victim after it. */
export function undoAll(trace: Trace, name: Name, because: RuleRef[] = []): void {
  const { undo } = trace.of(name);
  const notes: string[] = [];
  const rules: RuleRef[] = [...because];
  for (const { key, before } of undo.toReversed()) {
    if (before !== undefined) {
      const records = trace.server.records.map((record) => (record.key === key ? before : record));
      trace.server = { ...trace.server, records };
      continue;
    }
    const removed = removeRecord(trace, key);
    notes.push(`${keyText(key)} を消す`, ...removed.notes);
    rules.push(...removed.rules);
  }
  if (undo.length > 0) {
    trace.show({
      text: `${name} が変えた行を、すべて変更前に戻す`,
      note: notes.length === 0 ? undefined : notes.join("。"),
      rules,
      focus: { keys: [...new Set(undo.map(({ key }) => key))], names: [name] },
    });
  }
  finish(trace, name, `${name} のロールバックを終える`, because);
}

export function rollBack(trace: Trace, name: Name): void {
  undoAll(trace, name);
  trace.end(`${name} の行は変更前に戻り、行ロックはすべて解放された`);
}

/** Takes a record with a deletion mark off the page. */
export function purge(trace: Trace, key: number): void {
  const { notes, rules, ended } = removeRecord(trace, key);
  trace.show({
    text: `${keyText(key)} を、パージで消す`,
    note: notes.length === 0 ? `${keyText(key)} に、行ロックは無かった` : notes.join("。"),
    rules,
    focus: { keys: [key], names: ended },
  });
  trace.end(`${keyText(key)} が、インデックスから外れた`);
}
