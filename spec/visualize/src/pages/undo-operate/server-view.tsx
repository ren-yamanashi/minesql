import { ROWS, type RowId, SEGMENTS, SESSIONS, type SessionId } from "./scale";
import { colorOf, focusClass, pointerText } from "./appearance";
import { type Row, type Server, type Transaction } from "./server";
import { SegmentView } from "./segment-view";
import type { Focus } from "./simulate/trace";
import "./server-view.css";

function RowCard({ server, id, row, isFocused }: { server: Server; id: RowId; row?: Row; isFocused: boolean }) {
  if (row === undefined) {
    return (
      <li className={`undo-row is-empty${focusClass(isFocused)}`}>
        <h4>行 {id}</h4>
        <p>無い</p>
      </li>
    );
  }
  // Nobody reads the undo log of an insertion after its transaction
  const isUnread = row.pointer.kind === "insert" && colorOf(server, row.by) === "is-ended";
  return (
    <li className={`undo-row ${colorOf(server, row.by)}${focusClass(isFocused)}`}>
      <h4>行 {id}</h4>
      <p className="undo-value">{row.isDeleted ? <del>{row.value}</del> : row.value}</p>
      <p>ID {row.by}</p>
      <p className={isUnread ? "is-unread" : undefined}>→ {pointerText(row.pointer)}</p>
      {row.isDeleted && <p className="undo-deleted">削除マーク</p>}
    </li>
  );
}

function SessionCard({ name, transaction, isFocused }: SessionProps) {
  return (
    <li className={`undo-session ${transaction === undefined ? "is-empty" : `is-by-${name}`}${focusClass(isFocused)}`}>
      <strong>セッション {name}</strong>
      {transaction === undefined ? (
        "トランザクションは無い"
      ) : (
        <>
          <span>トランザクション ID {transaction.id}</span>
          <span>ステートメントの開始時点 {transaction.savepoint}</span>
          <span>次の undo ログレコードの番号 {transaction.next}</span>
        </>
      )}
    </li>
  );
}
type SessionProps = { name: SessionId; transaction?: Transaction; isFocused: boolean };

/** The rows of the table and the transactions, over the rollback segments with the undo logs. */
export function ServerView({ server, focus = {} }: { server: Server; focus?: Focus }) {
  return (
    <div className="undo-server">
      <h3>
        テーブルの行{" "}
        <small>
          値、最後に変えたトランザクションの ID、ロールバックポインタ (「→ 1-10 の 2」は、undo テーブルスペース 1
          のページ 10 の 2 マス目)
        </small>
      </h3>
      <ul className="undo-rows">
        {ROWS.map((id) => (
          <RowCard
            key={id}
            server={server}
            id={id}
            row={server.rows[id]}
            isFocused={focus.rows?.includes(id) ?? false}
          />
        ))}
      </ul>
      <ul className="undo-sessions">
        {SESSIONS.map((name) => (
          <SessionCard
            key={name}
            name={name}
            transaction={server.sessions[name]}
            isFocused={focus.sessions?.includes(name) ?? false}
          />
        ))}
      </ul>
      <div className="undo-segments">
        {SEGMENTS.map((id) => (
          <SegmentView key={id} server={server} id={id} focus={focus} />
        ))}
      </div>
    </div>
  );
}
