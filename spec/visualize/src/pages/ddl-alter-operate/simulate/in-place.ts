import { visits } from "../../operate/simulate/trace";
import { type Change, changeText } from "../statement";
import { changed } from "./definition";
import { commit } from "./finish";
import { ruleRef, type Trace } from "./trace";

const NOTES: Partial<Record<Change["kind"], string>> = {
  "add index": "エントリーを集めて並べ替え、B+Tree に入れる。途中は「シミュレーション (INPLACE)」で見られる",
  "drop index": "B+Tree は、コミットするまで解放しない。解放を、コミットしたら行う操作として記録する",
  "modify column": "定義の長さだけを書き換える。レコードは書き換えない",
};

/** Makes and drops indexes and changes the definition, and leaves the records of the table as they are. */
export function alterInPlace(trace: Trace): string {
  trace.show({
    path: visits("inplace", "instruct-prepare", "is-rebuild:no"),
    text: "準備の段に入る",
    note: "テーブルは作り直さない",
    rules: [ruleRef("inplace-phases")],
  });
  // The main phase makes the indexes, before the phase of the commit changes the rest
  const isMade = ({ kind }: Change): boolean => kind === "add index";
  const { changes } = trace.statement;
  for (const change of [...changes.filter(isMade), ...changes.filter((one) => !isMade(one))]) {
    trace.setTable(changed(trace.server.table, change));
    if (change.kind === "drop index") trace.set({ log: [...trace.server.log, `${change.name} の B+Tree の解放`] });
    const isDrop = change.kind === "drop index";
    trace.show({
      text: `変更を行う: ${changeText(change)}`,
      note: NOTES[change.kind] ?? "レコードは書き換えない",
      rules: isDrop ? [ruleRef("inplace-ddl-log", "rows.1")] : [],
      focus: focusOf(change),
    });
  }
  commit(trace);
  return "テーブルを作り直さずに終えた。レコードは変わらない";
}

function focusOf(change: Change) {
  if (change.kind === "rename column") return { at: "table" as const, columns: [change.to] };
  if (change.kind === "modify column") return { at: "table" as const, columns: [change.column] };
  const parts = change.kind === "drop index" ? (["keys", "log"] as const) : (["keys"] as const);
  return { at: "table" as const, parts };
}
