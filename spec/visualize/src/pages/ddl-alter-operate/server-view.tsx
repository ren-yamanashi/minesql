import { currentColumns, idOf, type Server, valueText } from "./server";
import type { Focus } from "./simulate/trace";
import { changeText, METHOD_TEXTS, replacedTableText, statementText } from "./statement";
import { classOf, isPart, TableView } from "./table-view";
import "./server-view.css";

type Props = { server: Server; focus: Focus };

function StatementView({ server: { statement }, focus }: Props) {
  if (statement === undefined)
    return (
      <section>
        <h3>ALTER TABLE</h3>
        <p className="is-none">処理している ALTER TABLE は無い</p>
      </section>
    );
  const { changes, verdicts, method, error, wrong } = statement;
  return (
    <section>
      <h3>ALTER TABLE</h3>
      <code>{statementText(statement)}</code>
      <table className="ddl-alter-verdicts">
        <tbody>
          {changes.map((change, at) => (
            <tr key={changeText(change)} className={classOf(focus.change === at && "is-focused")}>
              <th>{changeText(change)}</th>
              <td className={classOf(wrong === at ? "is-failed" : verdicts[at] && `is-${verdicts[at]}`)}>
                {wrong === at ? "エラー" : verdicts[at] === undefined ? "調べていない" : METHOD_TEXTS[verdicts[at]]}
              </td>
            </tr>
          ))}
          <tr className={classOf(isPart(focus, "method") && "is-focused")}>
            <th>全体の方式</th>
            <td className={classOf(method && `is-${method}`, error !== undefined && "is-failed")}>
              {method === undefined ? error === undefined && "決めていない" : METHOD_TEXTS[method]}
              {error !== undefined && ` エラー: ${error}`}
            </td>
          </tr>
        </tbody>
      </table>
    </section>
  );
}

function Collected({ server: { collected = [], other }, focus }: Props) {
  if (other === undefined || collected.length === 0) return null;
  return (
    <section>
      <h3>
        一時ファイル <small>新しいテーブルに入れるエントリーを、({other.primaryKey.join(", ")}) の順に並べ替える</small>
      </h3>
      <ol className={classOf("ddl-alter-chips", isPart(focus, "collected") && "is-focused")}>
        {collected.map((row) => (
          <li key={idOf(other, row)}>
            ({row.values.map((value) => (value === undefined ? "値なし" : valueText(value))).join(", ")})
          </li>
        ))}
      </ol>
    </section>
  );
}

function Log({ server: { log }, focus }: Props) {
  return (
    <section>
      <h3>
        DDL ログ <small>コミットしたら行う操作の記録</small>
      </h3>
      <ol className={classOf("ddl-alter-chips", isPart(focus, "log") && "is-focused")}>
        {log.map((record) => (
          <li key={record}>{record}</li>
        ))}
        {log.length === 0 && <li className="is-rest">記録は無い</li>}
      </ol>
    </section>
  );
}

function ReadView({ server: { table, read }, focus }: Props) {
  if (read === undefined) return null;
  return (
    <section>
      <h3>読んだ結果</h3>
      <table>
        <thead>
          <tr>
            {currentColumns(table).map(({ name }) => (
              <th key={name} className="is-name">
                {name}
              </th>
            ))}
          </tr>
        </thead>
        <tbody>
          {read.map((values, at) => (
            <tr key={idOf(table, table.rows[at])} className={classOf(focus.read === at && "is-focused")}>
              {values.map(({ value, isKept }, place) => (
                <td key={place} className={classOf(isKept && "is-kept")}>
                  {valueText(value)}
                </td>
              ))}
            </tr>
          ))}
        </tbody>
      </table>
    </section>
  );
}

/** The statement with its judgment, over the tables that it works on. */
export function ServerView({ server, focus = {} }: { server: Server; focus?: Focus }) {
  const { table, other, old, isMarked, statement } = server;
  return (
    <div className="ddl-alter-server">
      <StatementView server={server} focus={focus} />
      <TableView table={table} place="table" title="クラスタ化インデックスのレコード" focus={focus} />
      <ReadView server={server} focus={focus} />
      <Collected server={server} focus={focus} />
      {other !== undefined && (
        <TableView
          table={other}
          place="other"
          title={statement?.method === "copy" ? "中間テーブル" : "作り直しで作る新しいテーブル"}
          isMarked={isMarked}
          focus={focus}
        />
      )}
      {old !== undefined && (
        <TableView
          table={old}
          place="old"
          title={`入れ替えて別の名前にした、${replacedTableText(statement?.method)}`}
          focus={focus}
        />
      )}
      <Log server={server} focus={focus} />
    </div>
  );
}
