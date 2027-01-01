import { classOf, isAt } from "./class-of";
import { DdlLogView } from "./ddl-log-view";
import { ReaderView } from "./reader-view";
import { RowLogView } from "./row-log-view";
import { NAMES } from "./scale";
import { type Entry, entryText, isRebuild, isSameEntry, isUnique, type Server, type Statement } from "./server";
import type { Focus } from "./simulate/trace";
import { NewTableView, OldTable } from "./table-view";
import "./server-view.css";

type Props = { server: Server; focus: Focus };

export const STATEMENT_TEXTS: Record<Statement, string> = {
  "add index": "ADD INDEX (c)",
  "add unique index": "ADD UNIQUE INDEX (c)",
  "add column": "ADD COLUMN d INT, ALGORITHM=INPLACE",
  "add column and unique index": "ADD COLUMN d INT, ADD UNIQUE INDEX (c), ALGORITHM=INPLACE",
  "change primary key": "DROP PRIMARY KEY, ADD PRIMARY KEY (c, id)",
};

/** The stage that the DDL is in, by what it does next: 0 before the preparation, and 3 after the end. */
const STAGES = ["準備", "本体", "コミット"] as const;
const doneOf = ({ next, failedAt = next }: Server): number => {
  if (failedAt === "prepare") return 0;
  if (failedAt === "committed") return 3;
  return failedAt === "commit" ? 2 : 1;
};

function Progress({ server }: { server: Server }) {
  const { next, statement, ddlId } = server;
  const hasFailed = next === "roll back" || next === "rolled back";
  const done = doneOf(server);
  return (
    <section className="ddl-inplace-progress">
      <h3>
        DDL: {STATEMENT_TEXTS[statement]}{" "}
        <small>
          {isRebuild(statement) && "テーブルを作り直す。"}
          {ddlId === undefined ? "トランザクションは、まだ始まっていない" : `トランザクションの ID ${ddlId}`}
        </small>
      </h3>
      <ol>
        {STAGES.map((name, at) => (
          <li key={name} className={classOf(at < done && "is-done", at === done && done > 0 && "is-now")}>
            {name}
          </li>
        ))}
        {hasFailed && <li className="is-failed">{next === "roll back" ? "失敗した" : "失敗し、戻し終えた"}</li>}
      </ol>
    </section>
  );
}

function Transactions({ server }: { server: Server }) {
  return (
    <section>
      <h3>DML のトランザクション</h3>
      <ul className="ddl-inplace-chips">
        {NAMES.map((name) => {
          const one = server.transactions[name];
          return (
            <li key={name} className={one === undefined ? "is-rest" : `is-${name.toLowerCase()}`}>
              {one === undefined ? `${name}: 進行中でない` : `${name}: ID ${one.id}、変更 ${one.changes.length} 件`}
            </li>
          );
        })}
      </ul>
    </section>
  );
}

function Entries({ entries, focused = [] }: { entries: readonly Entry[]; focused?: readonly Entry[] }) {
  return (
    <ul className="ddl-inplace-chips">
      {entries.map((entry) => (
        <li
          key={entryText(entry)}
          className={classOf(
            entry.isDeleted && "is-gone",
            focused.some((one) => isSameEntry(one, entry)) && "is-focused",
          )}
        >
          {entryText(entry)}
        </li>
      ))}
      {entries.length === 0 && <li className="is-rest">エントリーは無い</li>}
    </ul>
  );
}

function Build({ server: { buildFile, statement }, focus }: Props) {
  // The rebuild that keeps the order of the primary key has no temporary file at any time
  if (statement === "add column") return null;
  return (
    <section>
      <h3>インデックスの構築の一時ファイル</h3>
      <div className={classOf("ddl-inplace-box", isAt(focus, "build file") && "is-focused")}>
        {buildFile === undefined ? (
          <p className="is-none">無い</p>
        ) : (
          <>
            <Entries entries={buildFile.entries} focused={focus.entries} />
            <p>{buildFile.isSorted ? "インデックスの順に並べ替えた" : "集めた順 (id の順) のまま"}</p>
          </>
        )}
      </div>
    </section>
  );
}

function Tree({ server: { index, newTable, next, statement }, focus }: Props) {
  const isOfTable = isRebuild(statement);
  if (isOfTable && !isUnique(statement)) return null;
  const entries = next === "rolled back" ? undefined : (index?.entries ?? newTable?.entries);
  return (
    <section>
      <h3>{isOfTable ? `${index ? "" : "新しいテーブルの "}c のインデックス` : "作るインデックス"}の B+Tree</h3>
      <div className={classOf("ddl-inplace-box", isAt(focus, "index") && "is-focused")}>
        {entries === undefined ? (
          <p className="is-none">無い</p>
        ) : (
          <Entries entries={entries} focused={isOfTable && newTable ? [] : focus.entries} />
        )}
        {index !== undefined && (
          <p>
            作成の状態: <strong>{index.state}</strong>、作ったトランザクションの ID: {index.trxId}
            {index.rowLogId !== undefined && `、行ログの最大の ID: ${index.rowLogId}`}
            {index.isCorrupted && "、破損の印が付いている"}
            {index.isDirty && "、ページはまだ書き出していない"}
          </p>
        )}
      </div>
    </section>
  );
}

/** The rows that the DML changes at the left, and what the DDL makes of them at the right, over the two logs. */
export function ServerView({ server, focus = {} }: { server: Server; focus?: Focus }) {
  return (
    <div className="ddl-inplace-server">
      <Progress server={server} />
      <div className="ddl-inplace-columns">
        <div>
          <OldTable server={server} focus={focus} />
          <Transactions server={server} />
        </div>
        <div>
          <Build server={server} focus={focus} />
          <NewTableView server={server} focus={focus} />
          <Tree server={server} focus={focus} />
        </div>
      </div>
      <RowLogView server={server} focus={focus} />
      <DdlLogView server={server} focus={focus} />
      <ReaderView server={server} focus={focus} />
    </div>
  );
}
