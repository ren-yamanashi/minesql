import type { RuleRef } from "../../operate/model-text";
import {
  entryText,
  isRebuild,
  type LoggedRow,
  type NewKey,
  type RebuildRecord,
  type Row,
  type Server,
  type Statement,
} from "../server";
import { writeRecord } from "./row-log";
import type { Trace } from "./trace";

/** Whether a DML has to write its change of the clustered index to the row log as well. */
export const isRebuilding = ({ statement, rowLog }: Server): boolean => isRebuild(statement) && rowLog !== undefined;

const loggedOf = ({ key, value, by }: Row): LoggedRow => ({ key, value, by });
const keyOf = (statement: Statement, { key, value, by }: Row): NewKey =>
  statement === "change primary key" ? { key, value, by } : { key, by };

/** The record of a change from one version of a row to another. A row that is not there, or is only marked, is none. */
function recordOf(statement: Statement, before: Row | undefined, now: Row | undefined): RebuildRecord {
  const wasThere = before !== undefined && !before.isDeleted;
  if (now === undefined || now.isDeleted) {
    if (!wasThere) throw new Error("no change of a row");
    return { kind: "削除 (作り直し)", oldKey: keyOf(statement, before) };
  }
  if (!wasThere) return { kind: "挿入 (作り直し)", row: loggedOf(now) };
  const row = loggedOf(now);
  if (statement !== "change primary key") return { kind: "更新 (作り直し)", row };
  return { kind: "更新 (作り直し)", row, oldKey: keyOf(statement, before) };
}

/** The row for each kind of record, in the rules that have a row for each. */
export const ROWS = { "挿入 (作り直し)": 1, "更新 (作り直し)": 2, "削除 (作り直し)": 3 } as const;

const noteOf = (record: RebuildRecord): string => {
  if (record.kind === "挿入 (作り直し)") return "挿入の記録に、挿入した行のレコードを入れる";
  if (record.kind === "削除 (作り直し)")
    return "削除の記録に、新しい定義での主キーと、変更前のトランザクション ID とロールバックポインタを入れる";
  const { oldKey } = record;
  if (oldKey === undefined) return "主キーの定義が変わらないので、更新の記録には、更新後の行のレコードだけを入れる";
  const text = entryText({ key: oldKey.key, value: oldKey.value ?? 0 });
  return `主キーの定義が変わるので、更新の記録に、更新前の行の主キー ${text} と、変更前のトランザクション ID とロールバックポインタも入れる`;
};

/** Writes a change of the clustered index to the row log of the rebuild. */
export function writeRebuild(trace: Trace, before: Row | undefined, now: Row | undefined): void {
  const both = { rule: "row-log-of-rebuild" };
  if (trace.rowLog.hasError) {
    trace.show({
      text: "行ログには書かない",
      note: "行ログが上限に達したので、新しいテーブルは完成しない",
      rules: [{ rule: "row-log-limit" }],
    });
    return;
  }
  const record = recordOf(trace.server.statement, before, now);
  const rules: RuleRef[] = [both, { rule: "row-log-records", part: `rows.${ROWS[record.kind]}` }];
  if (record.kind === "更新 (作り直し)") rules.push({ rule: "old-primary-key" });
  writeRecord(trace, record, { note: noteOf(record), rules });
}
