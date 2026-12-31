import { valueText } from "../server";
import type { Change } from "../statement";
import { changedInstantly, implicitDefault } from "./definition";
import { commit } from "./finish";
import { ruleRef, type Trace } from "./trace";

const columnIn = (change: Change): string[] => {
  if (change.kind === "rename column") return [change.to];
  return "column" in change ? [change.column] : [];
};

/** Changes the definition alone. The records stay as they are. */
export function alterInstantly(trace: Trace): string {
  const { changes } = trace.statement;
  if (changes.some(({ kind }) => kind !== "rename column")) {
    const rowVersion = trace.server.table.rowVersion + 1;
    trace.setTable({ rowVersion });
    trace.show({
      text: "テーブルの行バージョンを 1 つ進める",
      note: `これから書くレコードの行バージョンは ${rowVersion} になる。変更の数によらず、1 つの ALTER TABLE で 1 つ進める`,
      rules: [ruleRef("bump-row-version")],
      focus: { at: "table", parts: ["row version"] },
    });
  }
  trace.setTable(changes.reduce(changedInstantly, trace.server.table));
  const defaults = changes.flatMap((change) =>
    change.kind === "add column" ? [`${change.column} の既定値 (${valueText(implicitDefault(change.type))})`] : [],
  );
  trace.show({
    text: "テーブルの定義を変える",
    note: `レコードは書き換えない${defaults.length > 0 ? `。${defaults.join(" と ")} を、定義に控える` : ""}`,
    rules: [ruleRef("instant-definition"), ...(defaults.length > 0 ? [ruleRef("keep-default")] : [])],
    focus: { at: "table", columns: changes.flatMap(columnIn) },
  });
  commit(trace);
  return "行を書き換えずに、定義だけを変えた";
}
