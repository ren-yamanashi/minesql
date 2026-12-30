import { visits } from "../../operate/simulate/trace";
import type { Name } from "../scale";
import { atOrAfter, keyText, type Paused, type Statement } from "../server";
import { changeFound, insert } from "./change";
import { search } from "./read";
import type { Trace } from "./trace";

function readText(owner: Name, keys: readonly number[]): string {
  return keys.length === 0 ? `${owner} が読んだ行は無い` : `${owner} が、${keys.map(keyText).join("、")} を読んだ`;
}

/** Runs the statement from the start, or from where it stopped. It ends unless it has to wait again. */
export function runStatement(trace: Trace, owner: Name, statement: Statement, from?: Paused): void {
  if (statement.kind === "insert") {
    const result = insert(trace, owner, statement);
    if (result !== undefined) trace.end(result);
    return;
  }
  const read = search(trace, owner, statement, from);
  if (read === undefined) return;
  if (statement.kind === "read") {
    trace.end(readText(owner, read));
  } else if (read.length === 0) {
    trace.end(`${owner} が変える行は無い`);
  } else {
    changeFound(trace, owner, statement);
    trace.end(`${owner} が、${keyText(statement.key)} を${statement.kind === "update" ? "更新" : "削除"}した`);
  }
}

/** Puts the cursor back to the record that the statement stopped at, or to the first one after it. */
function restoreCursor(trace: Trace, owner: Name, { at, modified }: Paused): void {
  const isSameCount = modified === trace.server.modified;
  const key = atOrAfter(trace.server, at);
  const isCommitted = trace.of(owner).level === "READ COMMITTED";
  const counts = `ページの変更回数は、保存した ${modified} と${isSameCount ? "同じ" : `違う ${trace.server.modified}`}`;
  const steps = isSameCount ? ["is-same-count:yes", "restore-same"] : ["is-same-count:no", "search-again"];
  trace.show({
    path: visits("resume-after-wait", "restore", ...steps, "retry"),
    text: `${owner} のカーソルの位置を戻し、${keyText(key)} からやり直す`,
    note: key === at ? counts : `${counts}。${keyText(at)} はもう無いので、次のレコードへ進める`,
    rules: key !== at && isCommitted ? [{ rule: "rc-forget-new-lock" }] : [],
    focus: { keys: [key], names: [owner] },
  });
}

/** Goes on with the statement of a transaction whose wait has ended. */
export function goOn(trace: Trace, owner: Name): void {
  const { paused } = trace.of(owner);
  if (paused === undefined) throw new Error(`${owner} has nothing to go on with`);
  trace.set(owner, { paused: undefined });
  const { statement } = paused;
  if (statement.kind === "insert") {
    trace.show({
      text: `${owner} の挿入を、位置を探すところからやり直す`,
      note: `${keyText(statement.key)} を挿入する位置を、探し直す`,
      rules: [{ rule: "insert-retry" }],
      focus: { keys: [atOrAfter(trace.server, statement.key)], names: [owner] },
    });
  } else {
    restoreCursor(trace, owner, paused);
  }
  runStatement(trace, owner, statement, paused);
}
