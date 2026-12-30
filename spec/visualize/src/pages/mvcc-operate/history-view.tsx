import { colorOf, focusClass } from "./appearance";
import { SEGMENTS } from "./scale";
import { historyOf, type Server, type UndoLog } from "./server";
import type { Focus } from "./simulate/trace";

type Props = { server: Server; focus: Focus };

const RECORD_TEXT = { insert: "挿入", update: "更新", "update-deleted": "削除マークつきの更新", delete: "削除マーク" };

function LogView({ server, focus, log }: Props & { log: UndoLog }) {
  const { by, number, hasDeleteMark, records } = log;
  return (
    <li className={`mvcc-log ${colorOf(server, by)}${focusClass(focus.logs?.includes(by) ?? false)}`}>
      <strong>{number === undefined ? "進行中" : `トランザクション番号 ${number}`}</strong>
      <span>ID {by}</span>
      {number !== undefined && <span>削除マークを含むかの印 {hasDeleteMark ? 1 : 0}</span>}
      <p>
        {records.length === 0
          ? "undo ログレコードは無い"
          : records.map(({ no, kind, row }) => `${no}: 行 ${row} の${RECORD_TEXT[kind]}`).join("、")}
      </p>
    </li>
  );
}

/** The undo logs of updates by rollback segment: those in progress, and the History List from the newest. */
export function HistoryView({ server, focus }: Props) {
  const inProgress = server.logs.filter(({ kind, number }) => kind === "update" && number === undefined);
  return (
    <section>
      <h3>
        更新 undo ログ <small>コミットすると History List に入り、トランザクション番号の新しい順に並ぶ</small>
      </h3>
      <div className="mvcc-segments">
        {SEGMENTS.map((segment) => {
          const history = historyOf(server, segment).toReversed();
          return (
            <section key={segment}>
              <h4>undo テーブルスペース {segment + 1} のロールバックセグメント</h4>
              <ul>
                {inProgress
                  .filter((log) => log.segment === segment)
                  .map((log) => (
                    <LogView key={log.by} server={server} focus={focus} log={log} />
                  ))}
              </ul>
              <h4 className="mvcc-history">History List</h4>
              {history.length === 0 && <p className="mvcc-note">空</p>}
              <ul>
                {history.map((log) => (
                  <LogView key={log.by} server={server} focus={focus} log={log} />
                ))}
              </ul>
            </section>
          );
        })}
      </div>
    </section>
  );
}
