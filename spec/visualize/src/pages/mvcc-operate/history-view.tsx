import { colorOf, focusClass } from "./appearance";
import { PURGE_THREADS, SEGMENTS } from "./scale";
import { historyOf, purgeQueueOf, type Server, type UndoLog } from "./server";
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

/** The threads of the last round that the purge started, and what it decides those of the next round by. */
function ThreadsView({ server: { purgeThreads, purgeHistory, isActive }, focus }: Props) {
  return (
    <p className={`mvcc-threads${focusClass(focus.isThreads ?? false)}`}>
      <strong>パージのスレッド</strong>
      <span>設定の数 {PURGE_THREADS} 本</span>
      {purgeHistory === undefined ? (
        <span>パージは、まだ 1 回も始めていない</span>
      ) : (
        <>
          <span>直近の回に使う数 {purgeThreads} 本</span>
          <span>直近の回を始めたときの History List {purgeHistory} 件</span>
        </>
      )}
      <span>
        {purgeHistory === undefined ? "これまでの" : "直近の回を始めた後の"}サーバーの処理 {isActive ? "あり" : "無し"}
      </span>
    </p>
  );
}

/** The rollback segments that the purge reads next, from the one with the oldest undo log. */
function QueueView({ server, focus }: Props) {
  const queue = purgeQueueOf(server);
  return (
    <>
      <h4>
        パージの列 <small>パージが読む undo ログを持つロールバックセグメント。左が先頭</small>
      </h4>
      {queue.length === 0 && <p className="mvcc-note">空</p>}
      <ol className="mvcc-queue">
        {queue.map(({ segment, number }, at) => (
          <li key={segment} className={focusClass(at === 0 && (focus.isQueueHead ?? false))}>
            <strong>undo テーブルスペース {segment + 1} のロールバックセグメント</strong>
            <span>次に読むトランザクション番号 {number}</span>
          </li>
        ))}
      </ol>
    </>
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
      <ThreadsView server={server} focus={focus} />
      <QueueView server={server} focus={focus} />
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
