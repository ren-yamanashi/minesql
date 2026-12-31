import { OLD_NAME } from "../server";
import { replacedTableText } from "../statement";
import { ruleRef, type Trace } from "./trace";

/** Commits the statement, and carries out what the DDL log has kept for after the commit. */
export function commit(trace: Trace): void {
  const { log } = trace.server;
  trace.show({
    text: "DDL のトランザクションをコミットする",
    note: log.length > 0 ? "DDL ログの記録が残り、ここから先は取り消さない" : undefined,
    rules: [ruleRef("transaction-sync")],
    focus: { parts: log.length > 0 ? ["log"] : [] },
  });
  if (log.length === 0) return;
  trace.set({ log: [], old: undefined });
  trace.show({
    text: "DDL ログを再生する",
    note: `挿入した順の逆に ${log.length} 件を再生し、再生した記録を消す`,
    rules: [ruleRef("replay-after-commit"), ruleRef("replay-order")],
    focus: { parts: ["log"] },
  });
}

/** Gives the filled table the name of the table that it takes the place of. */
export function swap(trace: Trace): void {
  const { table } = trace.server;
  trace.set({
    table: { ...trace.other, name: table.name },
    other: undefined,
    old: { ...table, name: OLD_NAME },
    collected: undefined,
  });
}

/** Records what the flow that drops a table leaves for after the commit. */
export function dropOld(trace: Trace): void {
  const old = `${replacedTableText(trace.statement.method)} (${OLD_NAME})`;
  trace.set({ log: [...trace.server.log, `${old} の動的メタデータの控えの削除`, `${old} のファイルの削除`] });
}
