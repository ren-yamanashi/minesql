import { BLOCK, LIMIT, NAMES } from "./scale";
import { type Entry, entryText, holderOf, isSameEntry, type RowLogRecord, type Server } from "./server";
import type { Focus } from "./simulate/trace";
import "./server-view.css";

type Props = { server: Server; focus: Focus };

const classOf = (...names: (string | false | undefined)[]): string => names.filter(Boolean).join(" ");
const isAt = (focus: Focus, part: NonNullable<Focus["parts"]>[number]): boolean => focus.parts?.includes(part) ?? false;

/** The stage that the DDL is in, by what it does next: 0 before the preparation, and 3 after the end. */
const STAGES = ["準備", "本体", "コミット"] as const;
const LOG_STATES = {
  deleted: "B+Tree の解放の記録 (DDL のトランザクションが消した。未コミット)",
  left: "B+Tree の解放の記録 (コミット済み)",
} as const;
const doneOf = ({ next }: Server): number => {
  if (next === "prepare") return 0;
  if (next === "committed") return 3;
  return next === "commit" ? 2 : 1;
};

function Progress({ server, focus }: Props) {
  const { next, ddlLog } = server;
  const hasFailed = next === "roll back" || next === "rolled back";
  const done = doneOf(server);
  return (
    <section className="ddl-inplace-progress">
      <h3>DDL: c のインデックスを作る</h3>
      <ol>
        {STAGES.map((name, at) => (
          <li key={name} className={classOf(at < done && "is-done", at === done && done > 0 && "is-now")}>
            {name}
          </li>
        ))}
        {hasFailed && <li className="is-failed">{next === "roll back" ? "失敗した" : "失敗し、戻し終えた"}</li>}
      </ol>
      <p className={classOf(isAt(focus, "ddl log") && "is-focused")}>
        DDL ログ: {ddlLog.length === 0 ? "この DDL の記録は無い" : LOG_STATES[ddlLog[0].state]}
      </p>
    </section>
  );
}

function Rows({ server, focus }: Props) {
  return (
    <section>
      <h3>クラスタ化インデックスの行</h3>
      <table>
        <thead>
          <tr>
            <th>id</th>
            <th>c</th>
            <th>変えたトランザクション</th>
          </tr>
        </thead>
        <tbody>
          {server.rows.map((row) => {
            const holder = holderOf(server, row);
            return (
              <tr
                key={row.key}
                className={classOf(row.isDeleted && "is-gone", focus.keys?.includes(row.key) && "is-focused")}
              >
                <td>{row.key}</td>
                <td>{row.value}</td>
                <td className={holder && `is-${holder.toLowerCase()}`}>
                  {row.by}
                  {holder && ` (${holder})`}
                </td>
              </tr>
            );
          })}
        </tbody>
      </table>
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

function Build({ server: { buildFile }, focus }: Props) {
  return (
    <section>
      <h3>インデックスの構築の一時ファイル</h3>
      <div className={classOf("ddl-inplace-box", isAt(focus, "build file") && "is-focused")}>
        {buildFile === undefined ? (
          <p className="is-none">無い</p>
        ) : (
          <>
            <Entries entries={buildFile.entries} />
            <p>{buildFile.isSorted ? "インデックスの順に並べ替えた" : "集めた順 (id の順) のまま"}</p>
          </>
        )}
      </div>
    </section>
  );
}

function Tree({ server: { index, next }, focus }: Props) {
  const isTreeThere = index !== undefined && next !== "rolled back";
  return (
    <section>
      <h3>作るインデックスの B+Tree</h3>
      <div className="ddl-inplace-box">
        {isTreeThere ? <Entries entries={index.entries} focused={focus.entries} /> : <p className="is-none">無い</p>}
        {index !== undefined && (
          <p>
            作成の状態: <strong>{index.state}</strong>
            {index.isCorrupted && "、破損の印が付いている"}
            {index.isDirty && "、ページはまだ書き出していない"}
          </p>
        )}
      </div>
    </section>
  );
}

function Records({ records, isApplied }: { records: readonly RowLogRecord[]; isApplied?: boolean }) {
  return records.map((record, at) => (
    // The records of a block are only added at its end
    <span key={at} className={classOf(record.kind === "挿入" ? "is-insert" : "is-delete", isApplied && "is-gone")}>
      {record.kind} {entryText(record)}
      {record.by !== undefined && <small> {record.by}</small>}
    </span>
  ));
}

function RowLogView({ server: { rowLog, index }, focus }: Props) {
  if (rowLog === undefined)
    return (
      <section className="ddl-inplace-row-log">
        <h3>行ログ</h3>
        <p className="is-none">割り当てていない</p>
      </section>
    );
  const { blocks, applied, memory } = rowLog;
  return (
    <section className="ddl-inplace-row-log">
      <h3>
        行ログ <small>挿入の記録には、行を変えたトランザクションの ID も書く</small>
      </h3>
      <div className="ddl-inplace-blocks">
        <div className={classOf("ddl-inplace-block", isAt(focus, "memory") && "is-focused")}>
          <strong>メモリのブロック</strong>
          <small>
            {memory.length} / {BLOCK} 件
          </small>
          <Records records={memory} />
        </div>
        <div className={classOf("ddl-inplace-file", isAt(focus, "file") && "is-focused")}>
          <strong>一時ファイル</strong>
          <small>{index?.isCorrupted ? "上限に達した" : `ブロック ${LIMIT} つ分で上限に達する`}</small>
          <div>
            {Array.from({ length: LIMIT }, (_, at) => (
              <div key={at} className={classOf("ddl-inplace-block", blocks[at] === undefined && "is-rest")}>
                <Records records={blocks[at] ?? []} isApplied={at < applied} />
              </div>
            ))}
          </div>
        </div>
      </div>
    </section>
  );
}

/** The rows that the DML changes at the left, and what the DDL makes of them at the right, over the row log. */
export function ServerView({ server, focus = {} }: { server: Server; focus?: Focus }) {
  return (
    <div className="ddl-inplace-server">
      <Progress server={server} focus={focus} />
      <div className="ddl-inplace-columns">
        <div>
          <Rows server={server} focus={focus} />
          <Transactions server={server} />
        </div>
        <div>
          <Build server={server} focus={focus} />
          <Tree server={server} focus={focus} />
        </div>
      </div>
      <RowLogView server={server} focus={focus} />
    </div>
  );
}
