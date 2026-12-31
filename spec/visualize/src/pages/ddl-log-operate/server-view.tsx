import { contentsOf, type LogRecord, type Server, type Session, undeletedOf } from "./server";
import { statementText } from "./simulate/run";
import { STEP_NAMES } from "./simulate/statement";
import type { Focus } from "./simulate/trace";
import "./server-view.css";

const PENDING = {
  inserted: "DDL のトランザクションが挿入した (未コミット)",
  deleted: "DDL のトランザクションが消した (未コミット)",
} as const;

const classOf = (...names: (string | false | undefined)[]): string => names.filter(Boolean).join(" ");

function Files({ files, failsNextDelete, focus }: Pick<Server, "files" | "failsNextDelete"> & { focus: Focus }) {
  return (
    <section className="ddl-log-files">
      <h3>
        テーブルスペースのファイル {failsNextDelete && <small className="ddl-log-fails">次の削除は失敗する</small>}
      </h3>
      {files.length === 0 && <p className="ddl-log-none">ファイルは無い</p>}
      <div className="ddl-log-cards">
        {files.map(({ space, name, trees, isLeft }) => (
          <div
            key={space}
            className={classOf("ddl-log-card", isLeft && "is-left", focus.files?.includes(space) && "is-focused")}
          >
            <strong>{name}</strong> <small>space_id {space}</small>
            {isLeft && <p>削除に失敗して残った。どのテーブルのものでもない</p>}
            <ul>
              {trees.map(({ index, root, of }) => (
                <li key={index}>
                  {of}の B+Tree{" "}
                  <small>
                    index_id {index}、page_no {root}
                  </small>
                </li>
              ))}
              {trees.length === 0 && <li className="is-none">B+Tree は無い</li>}
            </ul>
          </div>
        ))}
      </div>
    </section>
  );
}

function LogRow({ record, isFocused }: { record: LogRecord; isFocused: boolean }) {
  const { id, thread, kind, pending } = record;
  return (
    <tr className={classOf(pending && `is-${pending}`, isFocused && "is-focused")}>
      <td>{id}</td>
      <td>{thread}</td>
      <td>{kind}</td>
      <td>{contentsOf(record).join("、")}</td>
      <td>{pending === undefined ? "コミット済み" : PENDING[pending]}</td>
    </tr>
  );
}

function Log({ log, nextRecord, focus }: { log: Server["log"]; nextRecord: number; focus: Focus }) {
  return (
    <section className="ddl-log-table">
      <h3>
        DDL ログ <small>次の記録の ID は {nextRecord}</small>
      </h3>
      <table>
        <thead>
          <tr>
            <th>ID</th>
            <th>スレッドの ID</th>
            <th>種類</th>
            <th>中身</th>
            <th>状態</th>
          </tr>
        </thead>
        <tbody>
          {log.map((record) => (
            <LogRow key={record.id} record={record} isFocused={focus.records?.includes(record.id) ?? false} />
          ))}
          {log.length === 0 && (
            <tr className="ddl-log-none">
              <td colSpan={5}>記録は無い</td>
            </tr>
          )}
        </tbody>
      </table>
    </section>
  );
}

const PHASES = {
  idle: "進行中の DDL は無い",
  ddl: "進行中",
  replaying: "再生の途中",
  stopped: "サーバーは止まっている",
  starting: "起動の途中 (DDL ログを再生する)",
} as const;
const ENDS = { committed: "コミット済み", "rolled back": "ロールバック済み" } as const;

/** The end of the DDL of the thread, with what goes on after it. */
function stateOf(server: Server, session: Session): string {
  const { phase, ddl } = session;
  if (ddl?.end !== undefined) return `${ENDS[ddl.end]}、${PHASES[phase]}`;
  const inserted = undeletedOf(server, session);
  return inserted === undefined ? PHASES[phase] : `${PHASES[phase]} (記録 ${inserted.id} を、まだ消していない)`;
}

function ThreadProgress({ server, session }: { server: Server; session: Session }) {
  const { thread, ddl, result } = session;
  return (
    <div className={classOf("ddl-log-thread", thread === server.thread && "is-current")}>
      <p>
        スレッド {thread}: {ddl !== undefined && <strong>{statementText(ddl.statement)}</strong>}{" "}
        {stateOf(server, session)}
      </p>
      {result !== undefined && (
        <p>
          直前のステートメントの結果: <strong>{result}</strong>
        </p>
      )}
      {ddl !== undefined && (
        <ol>
          {STEP_NAMES[ddl.statement.kind].map((name, at) => (
            <li key={name} className={at < ddl.done ? "is-done" : ""}>
              {name}
            </li>
          ))}
        </ol>
      )}
    </div>
  );
}

function DdlProgress(server: Server) {
  const { thread, phase, ddl, result, other } = server;
  const isRunning = phase !== "stopped" && phase !== "starting";
  const sessions = isRunning ? [{ thread, phase, ddl, result }, other] : [];
  return (
    <section className="ddl-log-progress">
      <h3>DDL のトランザクション</h3>
      {!isRunning && <p>{PHASES[phase]}</p>}
      {sessions
        .toSorted((one, another) => one.thread - another.thread)
        .map((session) => (
          <ThreadProgress key={session.thread} server={server} session={session} />
        ))}
    </section>
  );
}

type Item = { id: number; text: string };

function Items({ title, items, focused = [] }: { title: string; items: readonly Item[]; focused?: readonly number[] }) {
  return (
    <section>
      <h3>{title}</h3>
      <ul className="ddl-log-items">
        {items.map(({ id, text }) => (
          <li key={id} className={classOf(focused.includes(id) && "is-focused")}>
            {text}
          </li>
        ))}
        {items.length === 0 && <li className="is-none">無い</li>}
      </ul>
    </section>
  );
}

const named = ({ table, name }: { table: number; name: string }): Item => ({ id: table, text: `${name} (${table})` });

/** The disk, which a crash leaves as it is, over the memory of the server. */
export function ServerView({ server, focus = {} }: { server: Server; focus?: Focus }) {
  const { files, failsNextDelete, log, nextRecord, definitions, metadata, formats, phase } = server;
  return (
    <div className="ddl-log-server">
      <div className="ddl-log-zone">
        <p className="ddl-log-zone-name">ディスク (クラッシュしても残る)</p>
        <Files files={files} failsNextDelete={failsNextDelete} focus={focus} />
        <div className="ddl-log-pair">
          <Items title="コミットしたテーブルの定義" items={definitions.map(named)} focused={focus.definitions} />
          <Items
            title="動的メタデータの控え"
            items={metadata.map((id) => ({ id, text: `table_id ${id} の行` }))}
            focused={focus.metadata}
          />
        </div>
        <Log log={log} nextRecord={nextRecord} focus={focus} />
      </div>
      <div className={classOf("ddl-log-zone is-memory", phase === "stopped" && "is-stopped")}>
        <p className="ddl-log-zone-name">メモリ (クラッシュすると消える)</p>
        <DdlProgress {...server} />
        <Items title="テーブルの内部形式" items={formats.map(named)} focused={focus.formats} />
      </div>
    </div>
  );
}
