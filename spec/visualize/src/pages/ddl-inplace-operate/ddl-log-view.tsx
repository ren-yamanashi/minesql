import { classOf, isAt } from "./class-of";
import type { Server } from "./server";
import type { Focus } from "./simulate/trace";

const STATES = {
  inserted: "DDL のトランザクションが挿入した (未コミット)",
  deleted: "DDL のトランザクションが消した (未コミット)",
  left: "コミット済み。DDL の終わりに再生する",
} as const;

/** The records of the DDL in the DDL log, from the oldest. */
export function DdlLogView({ server: { ddlLog }, focus }: { server: Server; focus: Focus }) {
  return (
    <section className={classOf("ddl-inplace-ddl-log", isAt(focus, "ddl log") && "is-focused")}>
      <h3>DDL ログの、この DDL の記録</h3>
      {ddlLog.length === 0 ? (
        <p className="is-none">無い</p>
      ) : (
        <table>
          <thead>
            <tr>
              <th>ID</th>
              <th>記録</th>
              <th>対象</th>
              <th>状態</th>
            </tr>
          </thead>
          <tbody>
            {ddlLog.map(({ id, kind, target, state }) => (
              <tr key={id} className={classOf(state === "deleted" && "is-gone")}>
                <td>{id}</td>
                <td>{kind}</td>
                <td>{target}</td>
                <td>{STATES[state]}</td>
              </tr>
            ))}
          </tbody>
        </table>
      )}
    </section>
  );
}
