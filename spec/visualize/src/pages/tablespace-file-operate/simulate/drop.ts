import type { RuleRef } from "../../operate/model-text";
import { type DataFile, fileAt, idText, pathOf, type TableName, withFile, withoutFile } from "../disk";
import type { Trace } from "./trace";

const rule = (id: string, part?: string): RuleRef => ({ rule: id, part });

/** The deletion of the file of a table, which waits for the commit of the DDL. */
export function dropTable(trace: Trace, table: TableName): void {
  const path = pathOf(table);
  trace.setDisk({ ...trace.disk, ddlLog: [...trace.disk.ddlLog, { path, on: "commit" }] });
  trace.show({
    text: "ファイルの削除を DDL ログに記録する",
    note: `テーブル ${table} の削除の要求で、ストレージエンジンは、${path} の削除を DDL ログに記録する。この時点では、ファイルを消さない。DDL がロールバックすれば、テーブルもファイルも残る。`,
    rules: [rule("delete-tablespace")],
    focus: { files: [path], part: "ddlLog" },
  });
  trace.setDisk({ ...trace.disk, tables: trace.disk.tables.filter(({ name }) => name !== table) });
  trace.show({
    text: "DDL がコミットする: テーブルの定義が消える",
    note: `テーブルの削除の DDL がコミットし、テーブル ${table} の定義が消える。ファイルの削除の記録は、DDL ログに残っている。`,
    focus: { files: [path], part: "tables" },
  });
  trace.setDisk({
    ...withoutFile(trace.disk, path),
    ddlLog: trace.disk.ddlLog.filter((record) => record.path !== path),
  });
  trace.show({
    text: "コミットの後に DDL ログを再生し、ファイルを消す",
    note: `ストレージエンジンは、コミットの後に DDL ログの記録を再生し、${path} を消す。再生した記録は、DDL ログから消える。`,
    rules: [rule("delete-tablespace")],
    focus: { part: "ddlLog" },
  });
  trace.end(`テーブル ${table} のテーブルスペースが無くなった`);
}

/** The reader copies the file of a table to the path of another one, which the server does not notice. */
export function placeCopy(trace: Trace, from: TableName, to: TableName): void {
  const source = fileAt(trace.disk, pathOf(from)) as DataFile;
  const path = pathOf(to);
  trace.setDisk(withFile(trace.disk, { ...source, path, isPlaced: true }));
  trace.show({
    text: `${source.path} をコピーして、${path} に置く`,
    note: `読者が、サーバーを通さずに、${source.path} のコピーを ${path} に置く。コピーの先頭のページは、コピー元と同じテーブルスペース ID の ${idText(source.id as number)} を持つ。ディクショナリにも DDL ログにも、このファイルの記録は無い。`,
    focus: { files: [source.path, path], pages: [0] },
  });
  trace.end(`${path} に、テーブルスペース ID が ${idText(source.id as number)} のファイルが置かれた`);
}

/** The reader removes the file that the reader placed. */
export function removeCopy(trace: Trace, path: string): void {
  trace.setDisk(withoutFile(trace.disk, path));
  trace.show({
    text: `置いたファイル ${path} を消す`,
    note: `読者が、サーバーを通さずに、置いたファイル ${path} を消す。`,
  });
  trace.end(`${path} が無くなった`);
}
