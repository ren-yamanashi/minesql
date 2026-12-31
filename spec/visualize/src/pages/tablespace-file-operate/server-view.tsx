import { classOf } from "../boundary-operate/row-view";
import { type DataFile, type Disk, flagsText, idText, kindText, type Server, SYSTEM, sizeText } from "./disk";
import { FilePages } from "./file-pages";
import type { Focus, Found } from "./simulate/trace";
import "./server-view.css";

type Props = { server: Server; focus?: Focus; found?: readonly Found[] };

const NONE = <span className="is-none">まだ無い</span>;

function FileRows({ file, focus }: { file: DataFile; focus: Focus }) {
  const { path, kind, id, flags, pages, isPlaced } = file;
  const isSeen = focus.files?.includes(path) === true;
  const isHeader = isSeen && focus.part === "header";
  return (
    <>
      <tr className={classOf(isSeen && "is-focused", isPlaced && "is-placed")}>
        <th>
          <code>{path}</code>
          {isPlaced && <small>読者が置いたファイル</small>}
        </th>
        <td>{kindText[kind]}</td>
        <td className={classOf(isHeader && "is-seen")}>{id === undefined ? NONE : idText(id)}</td>
        <td className={classOf(isHeader && "is-seen")}>{flags === undefined ? NONE : flagsText(flags)}</td>
        <td className={classOf(isHeader && "is-seen")}>
          {pages === undefined ? <span className="is-none">描いていない</span> : sizeText(pages)}
        </td>
      </tr>
      {kind === "table" && (
        <tr className="files-inside">
          <td colSpan={5}>
            <FilePages file={file} focus={focus} />
          </td>
        </tr>
      )}
    </>
  );
}

function Dictionary({ disk, focus }: { disk: Disk; focus: Focus }) {
  const box = (part: Focus["part"]) => classOf("files-box", focus.part === part && "is-focused");
  return (
    <div className="files-parts">
      <div className={box("maxSpaceId")}>
        <h4>
          ディクショナリヘッダー <small>{SYSTEM} の page 3</small>
        </h4>
        <p>
          最大のテーブルスペース ID: <strong>{disk.maxSpaceId}</strong>
        </p>
      </div>
      <div className={box("ddlLog")}>
        <h4>DDL ログ</h4>
        {disk.ddlLog.length === 0 && <p className="is-none">記録は無い</p>}
        {disk.ddlLog.map(({ path, on }) => (
          <p key={path}>
            <code>{path}</code> を消す
            <small>{on === "commit" ? "DDL がコミットしたら再生する" : "DDL がロールバックしたら再生する"}</small>
          </p>
        ))}
      </div>
      <div className={box("tables")}>
        <h4>テーブルの定義</h4>
        {disk.tables.length === 0 && <p className="is-none">テーブルは無い</p>}
        {disk.tables.map(({ name, spaceId, roots }) => (
          <p key={name}>
            <strong>{name}</strong>
            <small>
              テーブルスペース ID {spaceId}、ルートページ番号 {roots.join("、")}
            </small>
          </p>
        ))}
      </div>
    </div>
  );
}

function MemoryBox({ server: { memory }, focus, found }: Props & { focus: Focus }) {
  return (
    <div className={classOf("files-box files-memory", memory === undefined && found === undefined && "is-stopped")}>
      <h4>
        メモリ <small>サーバーが動いている間だけある</small>
      </h4>
      {memory === undefined && found === undefined && <p className="is-none">サーバーは止まっている</p>}
      {memory !== undefined && (
        <p className={classOf(focus.part === "undoWidth" && "is-seen")}>
          undo 用の幅: <strong>{memory.undoWidth} MiB</strong>
        </p>
      )}
      {found !== undefined && (
        <table className={classOf("files-found", focus.part === "found" && "is-focused")}>
          <caption>起動時に読んだテーブルスペース ID と、ファイルのパス</caption>
          <tbody>
            {found.map(({ id, path }) => (
              <tr key={path} className={classOf(focus.part === "found" && focus.files?.includes(path) && "is-seen")}>
                <th>{idText(id)}</th>
                <td>
                  <code>{path}</code>
                </td>
              </tr>
            ))}
          </tbody>
        </table>
      )}
    </div>
  );
}

/** The files of the data directory with what the dictionary has of them, and the memory of the server. */
export function ServerView({ server, focus = {}, found }: Props) {
  return (
    <div className="files">
      <div className="files-box">
        <h4>
          ディスク <small>データディレクトリ</small>
        </h4>
        <table className="files-table">
          <thead>
            <tr>
              <th>ファイル</th>
              <th>種類</th>
              <th>テーブルスペース ID</th>
              <th>フラグ</th>
              <th>大きさ</th>
            </tr>
          </thead>
          <tbody>
            {server.disk.files.map((file) => (
              <FileRows key={file.path} file={file} focus={focus} />
            ))}
          </tbody>
        </table>
        <Dictionary disk={server.disk} focus={focus} />
      </div>
      <MemoryBox server={server} focus={focus} found={found} />
    </div>
  );
}
