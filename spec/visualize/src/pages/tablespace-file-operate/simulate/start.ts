import type { RuleRef } from "../../operate/model-text";
import { visits } from "../../operate/simulate/trace";
import { idText, newMemory, SYSTEM, scanned } from "../disk";
import type { Found, Trace } from "./trace";

const FLOW = "discover-files";
const rule = (id: string): RuleRef => ({ rule: id });

/** The files of the first tablespace ID that two files or more have. */
export function duplicateOf(found: readonly Found[]): Found[] {
  const same = found.map(({ id }) => found.filter((one) => one.id === id));
  return same.find((files) => files.length >= 2) ?? [];
}

export function stopServer(trace: Trace): void {
  trace.setMemory(undefined);
  trace.show({
    text: "サーバーを止める",
    note: "サーバーが止まり、メモリ上のものは無くなる。ファイル、ディクショナリヘッダー、DDL ログ、テーブルの定義は、ディスクに残る。",
  });
  trace.end("サーバーが止まった");
}

/** The discovery of the files at a startup, which stops the startup at two files of one tablespace ID. */
export function startServer(trace: Trace): void {
  const files = scanned(trace.disk);
  const paths = files.map(({ path }) => path);
  const undo = files.filter(({ kind }) => kind === "undo").length;
  trace.show({
    path: visits(FLOW, "scan"),
    note: `ストレージエンジンは、起動の最初にディレクトリを走査する。データのホームディレクトリと undo のディレクトリは、既定のままでデータディレクトリと同じ。走査に足すディレクトリは指定していない。.ibd のファイルが ${files.length - undo} 個、undo のファイルが ${undo} 個見つかる。`,
    rules: [rule("default-directories"), rule("directory-config")],
    focus: { files: paths },
  });
  const found: Found[] = files.map(({ id, path }) => ({ id: id as number, path }));
  trace.show({
    path: visits(FLOW, "read-id"),
    note: `ストレージエンジンは、見つけた ${files.length} 個のファイルの先頭のページ (page 0) から、テーブルスペース ID を読む。システムテーブルスペースのファイル ${SYSTEM} は、.ibd のファイルでも undo のファイルでもないので、読まない。`,
    focus: { files: paths, pages: [0] },
    found,
  });
  trace.show({
    path: visits(FLOW, "map"),
    note: "ストレージエンジンは、読んだテーブルスペース ID と、ファイルのパスの対応を作る。システムテーブルスペース以外のテーブルスペースは、この対応が持つパスだけで開く。",
    rules: [rule("open-by-found-path")],
    focus: { part: "found" },
    found,
  });
  const duplicate = duplicateOf(found);
  if (duplicate.length > 0) {
    const id = idText(duplicate[0].id);
    const names = duplicate.map(({ path }) => path);
    trace.show({
      path: visits(FLOW, "is-duplicate:yes", "stop"),
      note: `テーブルスペース ID が ${id} のファイルが、${names.join(" と ")} の ${names.length} つある。ストレージエンジンは、起動を止める。`,
      focus: { files: names, pages: [0], part: "found" },
      found,
    });
    trace.end(`起動を止めた: テーブルスペース ID が ${id} のファイルが ${names.length} つある`);
    return;
  }
  trace.setMemory(newMemory());
  trace.show({
    path: visits(FLOW, "is-duplicate:no"),
    text: "同じテーブルスペース ID のファイルは無いので、起動を続ける",
    note: "どのテーブルスペース ID も、ファイルは 1 つだけ。ストレージエンジンは、起動を続ける。",
    focus: { part: "found" },
    found,
  });
  trace.end("サーバーが起動した");
}
