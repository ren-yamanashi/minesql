import { type Name, NAMES } from "./scale";
import { isEnding, isReadOnly, type RowLock, type Server, type State, type Transaction } from "./server";
import type { Focus } from "./simulate/trace";
import "./transactions-view.css";

const STATES: Record<State, string> = { "not-started": "未開始", active: "進行中", committed: "コミット済み" };

function lockText({ row, kind }: RowLock): string {
  if (kind === "implicit") return `行 ${row} の暗黙のロック`;
  if (kind === "gap") return `行 ${row} があった位置のギャップロック`;
  return `行 ${row} の ${kind} のレコードロック`;
}

/** What the session can do next. */
function nowText(transaction: Transaction): string {
  const { statement, wait, isInBegin, ending } = transaction;
  if (isEnding(transaction)) return ending?.kind === "commit" ? "コミットの途中" : "ロールバックの途中";
  if (wait === "waiting") return "行ロックを待っている";
  if (wait === "granted") return "待ちが終わり、続きを進める前";
  if (statement !== undefined) return "ステートメントが終わる前";
  return isInBegin ? "BEGIN の中" : "BEGIN の外";
}

/** The undo log records by their numbers, with the savepoint before the first one that a statement would undo. */
function UndoRecords({ undo, savepoint, next }: Transaction) {
  return (
    <ol className="trx-undo">
      {undo.map(({ no, kind, row }) => (
        <li key={no} className={no === savepoint ? "is-savepoint" : undefined}>
          <b>{no}</b> 行 {row} の{kind === "insert" ? "挿入" : "更新"}
        </li>
      ))}
      <li className={`is-next${next === savepoint ? " is-savepoint" : ""}`}>
        <b>{next}</b> 次
      </li>
    </ol>
  );
}

function TransactionView({
  name,
  transaction,
  isFocused,
}: {
  name: Name;
  transaction: Transaction;
  isFocused: boolean;
}) {
  const { state, id, number, locks, savepoint } = transaction;
  const rowLocks = locks.filter(({ kind }) => kind !== "implicit");
  return (
    <li
      className={`trx-one is-by-${name}${state === "not-started" ? " is-empty" : ""}${isFocused ? " is-focused" : ""}`}
    >
      <h4>
        {name} <span className="trx-state">{STATES[state]}</span>
        {isReadOnly(transaction) && <em>読み取り専用</em>}
      </h4>
      <p>{nowText(transaction)}</p>
      <dl className="trx-values-of">
        <dt>トランザクション ID</dt>
        <dd>{id}</dd>
        <dt>トランザクション番号</dt>
        <dd>{number ?? "まだ無い"}</dd>
      </dl>
      <dl>
        <dt>undo</dt>
        <dd>
          <UndoRecords {...transaction} />
          <span className="trx-small">セーブポイントは undo ログレコードの番号 {savepoint}</span>
        </dd>
        <dt>行ロック</dt>
        <dd>
          {rowLocks.length} つ
          {locks.map((lock) => (
            <span key={`${lock.row} ${lock.kind}`} className="trx-small">
              {lockText(lock)}
            </span>
          ))}
        </dd>
      </dl>
    </li>
  );
}

/** The transactions of the three sessions side by side. */
export function TransactionsView({ server, focus }: { server: Server; focus: Focus }) {
  return (
    <ul className="trx-all">
      {NAMES.map((name) => (
        <TransactionView
          key={name}
          name={name}
          transaction={server.transactions[name]}
          isFocused={focus.names?.includes(name) ?? false}
        />
      ))}
    </ul>
  );
}
