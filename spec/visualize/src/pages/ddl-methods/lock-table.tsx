import { LOCKS, type Lock, type Maker, makers, OPERATION_TEXTS, operationsUnder } from "./locks";

function Under({ lock, maker }: { lock: Lock; maker: Maker }) {
  const operations = operationsUnder(lock, maker);
  return operations === "error" ? <td className="is-error">エラー</td> : <td>{OPERATION_TEXTS[operations]}</td>;
}

/** What each way lets the other transactions do, under each value of LOCK. */
export function LockTable() {
  return (
    <table className="rules-table ddl-methods-locks">
      <thead>
        <tr>
          <th>方式</th>
          <th>LOCK=DEFAULT か指定なし</th>
          {LOCKS.map((lock) => (
            <th key={lock}>LOCK={lock}</th>
          ))}
        </tr>
      </thead>
      <tbody>
        {makers.map((maker) => (
          <tr key={`${maker.name} ${maker.when}`}>
            <th>
              {maker.name}
              {maker.when !== undefined && <small>{maker.when}</small>}
            </th>
            <td>
              {OPERATION_TEXTS[maker.allowed]}
              {maker.note !== undefined && <small>{maker.note}</small>}
            </td>
            {maker.isLockable ? (
              LOCKS.map((lock) => <Under key={lock} lock={lock} maker={maker} />)
            ) : (
              <td colSpan={LOCKS.length}>
                ALGORITHM=INSTANT と一緒に指定すると、エラー。一緒に指定できるのは LOCK=DEFAULT だけ
              </td>
            )}
          </tr>
        ))}
      </tbody>
    </table>
  );
}
