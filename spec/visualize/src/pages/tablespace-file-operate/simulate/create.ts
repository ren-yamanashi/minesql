import type { RuleRef } from "../../operate/model-text";
import { visits } from "../../operate/simulate/trace";
import {
  type Body,
  type DataFile,
  fileAt,
  flagsText,
  indexText,
  pathOf,
  type SegmentKind,
  segmentText,
  type TableName,
  withFile,
} from "../disk";
import { FRAG_LIMIT, INITIAL_PAGES, INODE_PAGE, TABLE_FLAGS } from "../scale";
import type { Trace } from "./trace";

const FLOW = "create-tablespace";
const SEGMENT = "create-segment";
const rule = (id: string, part?: string): RuleRef => ({ rule: id, part });

function write(trace: Trace, file: DataFile, body: Body): DataFile {
  const next = { ...file, body };
  trace.setDisk(withFile(trace.disk, next));
  return next;
}

/** Gives the segment an inode and an ID. The first segment of the file makes the inode page. */
function reserveInode(trace: Trace, file: DataFile, of: SegmentKind, index: number): DataFile {
  const body = file.body as Body;
  const id = body.nextSegmentId;
  const isFirst = !body.hasInodePage;
  const next = write(trace, file, {
    ...body,
    hasInodePage: true,
    inodes: [...body.inodes, { id, of, index }],
    nextSegmentId: id + 1,
  });
  trace.show({
    path: [...(isFirst ? visits(FLOW, "create-segments") : []), ...visits(SEGMENT, "reserve-inode", "assign-id")],
    text: `${indexText(index)}の${segmentText[of]}: inode を確保し、segment ID ${id} を振る`,
    note: [
      isFirst
        ? `空きのある inode ページが無いので、frag ページを 1 つ確保して inode ページにする。page ${INODE_PAGE} が、最初の inode ページになる。`
        : "",
      `ストレージエンジンは、inode ページの未使用の inode (segment ID が 0) を 1 つ確保する。`,
      `FSP ヘッダーの次の segment ID は ${id}。この segment の ID を ${id} にして、FSP ヘッダーの値を ${id + 1} に進める。`,
    ].join(""),
    rules: [...(isFirst ? [rule("inode-page-refill")] : []), rule("unused-inode")],
    focus: { files: [file.path], pages: [INODE_PAGE], inodes: [id], part: "nextSegmentId" },
  });
  return next;
}

/** The two segments of one index. The segment for branch nodes takes the root page, and the other one is made on it. */
function createSegments(trace: Trace, file: DataFile, index: number): DataFile {
  const { path, id } = file;
  const page = INODE_PAGE + 1 + index;
  const reserved = reserveInode(trace, file, "branch", index);
  const body = reserved.body as Body;
  const allocated = write(trace, reserved, { ...body, roots: [...body.roots, { page, index, headers: 0 }] });
  trace.show({
    path: visits(SEGMENT, "has-header-page:no", "allocate-first", "is-allocated:yes"),
    text: `最初のページを割り当てる: page ${page}`,
    note: `ブランチノード用の segment は、segment header を置くページを指定せずに作る。そのため、続けて最初のページを割り当てる。新しい segment の使用ページ数は 0 で ${FRAG_LIMIT} 未満なので、frag ページを 1 つ払い出す。払い出した page ${page} が、${indexText(index)}のルートページになる。`,
    rules: [rule("allocate-page", "cases.6")],
    focus: { files: [path], pages: [page] },
  });
  const withRoot = (from: DataFile, headers: number): DataFile => {
    const { roots } = from.body as Body;
    return write(trace, from, {
      ...(from.body as Body),
      roots: roots.map((root) => (root.page === page ? { ...root, headers } : root)),
    });
  };
  const headed = withRoot(allocated, 1);
  trace.show({
    path: visits(SEGMENT, "write-header"),
    text: `segment header をルートページ (page ${page}) に書く`,
    note: `segment header は、テーブルスペース ID の ${id}、inode のページ番号の ${INODE_PAGE}、inode のページ内の位置を持つ。ストレージエンジンは、ブランチノード用の segment のものを、ルートページのページヘッダーに書く。`,
    rules: [rule("btree-segment-headers")],
    focus: { files: [path], pages: [page] },
  });
  const withLeaf = withRoot(reserveInode(trace, headed, "leaf", index), 2);
  trace.show({
    path: visits(SEGMENT, "has-header-page:yes", "write-header"),
    text: `ページを割り当てずに、segment header をルートページ (page ${page}) に書く`,
    note: `リーフノード用の segment は、ルートページ (page ${page}) を指定して作るので、ページを割り当てない。ストレージエンジンは、この segment の segment header も、ルートページのページヘッダーに書く。ルートページは、2 つの segment header を持つ。`,
    rules: [rule("leaf-segment-no-page"), rule("btree-segment-headers")],
    focus: { files: [path], pages: [page] },
  });
  return withLeaf;
}

/** The tablespace of a new table, with the roots of its indexes. */
export function createTable(trace: Trace, table: TableName, indexes: number): void {
  const path = pathOf(table);
  const before = trace.disk.maxSpaceId;
  const id = before + 1;
  trace.setDisk({ ...trace.disk, maxSpaceId: id });
  trace.show({
    path: visits(FLOW, "assign-id"),
    note: `ディクショナリヘッダーの最大値は ${before} で、メモリ上の最大値はこれより大きくない。新しいテーブルスペースの ID は ${before} + 1 = ${id}。ストレージエンジンは、${id} をディクショナリヘッダーの最大値に書く。`,
    rules: [rule("new-space-id")],
    focus: { part: "maxSpaceId" },
  });
  const place = rule("file-place", "rows.テーブルごとのテーブルスペース");
  if (fileAt(trace.disk, path) !== undefined) {
    trace.show({
      path: visits(FLOW, "create-file"),
      text: "同じパスのファイルが既にあるので、テーブルの作成をエラーにする",
      note: `テーブル ${table} のファイルの置き場所は、データディレクトリの ${path}。このパスのファイルが既にあるので、ストレージエンジンは、DDL ログに記録する前に、テーブルの作成をエラーにする。`,
      rules: [place],
      focus: { files: [path] },
    });
    trace.end(`エラー: ${path} が既にあるので、テーブル ${table} を作れない`);
    return;
  }
  let file: DataFile = { path, kind: "table", pages: INITIAL_PAGES };
  trace.setDisk(withFile({ ...trace.disk, ddlLog: [...trace.disk.ddlLog, { path, on: "rollback" }] }, file));
  trace.show({
    path: visits(FLOW, "create-file"),
    note: `テーブル ${table} のファイルの置き場所は、データディレクトリの ${path}。ストレージエンジンは、DDL がロールバックしたときにこのファイルを消せるように、ファイルの削除を DDL ログに記録する。それから、ファイルを ${INITIAL_PAGES} ページで作る。`,
    rules: [place, rule("file-per-table"), rule("initial-file-pages")],
    focus: { files: [path], part: "ddlLog" },
  });
  file = { ...file, id, flags: TABLE_FLAGS };
  file = write(trace, file, { hasInodePage: false, roots: [], inodes: [], nextSegmentId: 1 });
  trace.show({
    path: visits(FLOW, "init-header"),
    note: `ストレージエンジンは、先頭のページ (page 0) に、FSP ヘッダーと extent 記述子を書く。FSP ヘッダーのテーブルスペース ID は ${id}、ページ数は ${INITIAL_PAGES}、フラグは ${flagsText(TABLE_FLAGS)}、次の segment ID は 1。page 0 のページヘッダーの前後のページ番号の欄には、ページ番号ではなくバージョンを書く。`,
    rules: [
      rule("leading-pages"),
      rule("flags-by-kind", "rows.テーブルごとのテーブルスペース (DYNAMIC)"),
      rule("first-page-versions"),
    ],
    focus: { files: [path], pages: [0], part: "header" },
  });
  for (let index = 0; index < indexes; index += 1) file = createSegments(trace, file, index);
  const roots = (file.body as Body).roots.map(({ page }) => page);
  trace.setDisk({ ...trace.disk, tables: [...trace.disk.tables, { name: table, spaceId: id, roots }] });
  trace.show({
    path: visits(FLOW, "write-root"),
    note: `ストレージエンジンは、ルートページ番号の ${roots.join(" と ")} を、テーブル ${table} の定義に書き戻す。`,
    focus: { part: "tables" },
  });
  trace.setDisk({ ...trace.disk, ddlLog: trace.disk.ddlLog.filter((record) => record.path !== path) });
  trace.show({
    text: "DDL がコミットする: DDL ログの記録が消える",
    note: "テーブルの作成の DDL がコミットすると、ロールバックしたときのための記録は、DDL ログから消える。ロールバックした場合は、記録が残り、その再生でファイルを消す。",
    focus: { files: [path], part: "ddlLog" },
  });
  trace.end(`テーブル ${table} のテーブルスペース (ID ${id}) が、${path} にできた`);
}
