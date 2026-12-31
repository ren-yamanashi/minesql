import { classOf } from "../boundary-operate/row-view";
import { type Body, type DataFile, indexText, segmentText } from "./disk";
import { INODE_PAGE } from "./scale";
import type { Focus } from "./simulate/trace";

type Props = { file: DataFile; focus: Focus };

function Header({ body, isFocused }: { body: Body; isFocused: boolean }) {
  return (
    <>
      <strong>FSP ヘッダーと extent 記述子</strong>
      <small className={classOf(isFocused && "is-focused")}>次の segment ID: {body.nextSegmentId}</small>
    </>
  );
}

function Inodes({ body, focused }: { body: Body; focused: readonly number[] }) {
  return (
    <>
      <strong>inode ページ</strong>
      {body.inodes.map(({ id, of, index }) => (
        <small key={id} className={classOf(focused.includes(id) && "is-focused")}>
          segment ID {id}: {indexText(index)}、{of === "branch" ? "ブランチノード用" : "リーフノード用"}
        </small>
      ))}
    </>
  );
}

function Root({ index, headers }: { index: number; headers: number }) {
  return (
    <>
      <strong>{indexText(index)}のルートページ</strong>
      <small>{headers === 0 ? "segment header はまだ無い" : `segment header: ${headers} つ`}</small>
    </>
  );
}

/** The pages of the file of a table, one cell a page. */
export function FilePages({ file, focus }: Props) {
  const { body, pages = 0 } = file;
  const isSeen = focus.files?.includes(file.path) === true;
  const content = (page: number) => {
    if (body === undefined) return <small>まだ何も書いていない</small>;
    if (page === 0) return <Header body={body} isFocused={isSeen && focus.part === "nextSegmentId"} />;
    if (page === INODE_PAGE && body.hasInodePage)
      return <Inodes body={body} focused={isSeen ? (focus.inodes ?? []) : []} />;
    const root = body.roots.find((one) => one.page === page);
    return root === undefined ? <small>空き</small> : <Root index={root.index} headers={root.headers} />;
  };
  const isUsed = (page: number) =>
    body !== undefined &&
    (page === 0 || (page === INODE_PAGE && body.hasInodePage) || body.roots.some((root) => root.page === page));
  return (
    <ol className="files-pages">
      {Array.from({ length: pages }, (_, page) => (
        <li
          key={page}
          className={classOf(
            isUsed(page) ? "is-used" : "is-free",
            isSeen && focus.pages?.includes(page) && "is-focused",
          )}
        >
          <span>page {page}</span>
          {content(page)}
        </li>
      ))}
    </ol>
  );
}
