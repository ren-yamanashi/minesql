import { Fragment } from "react";
import { colorOf, focusClass } from "./appearance";
import { HistoryView } from "./history-view";
import { judge } from "./read-view";
import { type RowId, ROWS, SESSIONS } from "./scale";
import { type Server, type Version, versionsOf } from "./server";
import type { Focus } from "./simulate/trace";
import { ViewsView } from "./views-view";
import "./server-view.css";

type Props = { server: Server; focus: Focus };

/** The sessions that see the version, where a session sees the newest one that its Read View lets it. */
function seenBy({ sessions }: Server, versions: readonly Version[], at: number): string[] {
  return SESSIONS.filter((session) => {
    const view = sessions[session]?.view;
    return view !== undefined && versions.findIndex(({ by }) => judge(view, by).isVisible) === at;
  });
}

function RowView({ server, focus, row }: Props & { row: RowId }) {
  const { versions, end } = versionsOf(server, row);
  return (
    <li className="mvcc-row">
      <h4>行 {row}</h4>
      {versions.length === 0 && <p className="mvcc-note">無い</p>}
      <ol>
        {versions.map((version, at) => {
          const isFocused = focus.versions?.some((one) => one.row === row && one.at === at) ?? false;
          return (
            <Fragment key={`${version.by} ${version.pointer.no}`}>
              {at > 0 && <li className="mvcc-arrow">→</li>}
              <li
                className={`mvcc-version ${colorOf(server, version.by)}${at > 0 ? " is-old" : ""}${focusClass(isFocused)}`}
              >
                <b>{version.isDeleted ? <del>{version.value}</del> : version.value}</b>
                <span>ID {version.by}</span>
                {seenBy(server, versions, at).map((session) => (
                  <em key={session} className={`is-by-${session}`}>
                    {session} に見える
                  </em>
                ))}
              </li>
            </Fragment>
          );
        })}
        {versions.length > 0 && (
          <li className="mvcc-note">
            {end === "insert" ? "これより前に行は無い" : "これより前のバージョンは、もう作れない"}
          </li>
        )}
      </ol>
    </li>
  );
}

function SessionsView({ server: { sessions }, focus }: Props) {
  return (
    <ul className="mvcc-sessions">
      {SESSIONS.map((name) => {
        const transaction = sessions[name];
        const isFocused = focus.sessions?.includes(name) ?? false;
        return (
          <li
            key={name}
            className={`${transaction === undefined ? "is-empty" : `is-by-${name}`}${focusClass(isFocused)}`}
          >
            <strong>セッション {name}</strong>
            {transaction === undefined ? (
              <span>トランザクションは無い</span>
            ) : (
              <span>
                {transaction.level}、{transaction.id === 0 ? "ID はまだ無い" : `ID ${transaction.id}`}
              </span>
            )}
          </li>
        );
      })}
    </ul>
  );
}

/** The versions of the rows, over the Read Views that choose among them and the undo logs that hold the old ones. */
export function ServerView({ server, focus = {} }: { server: Server; focus?: Focus }) {
  return (
    <div className="mvcc-server">
      <SessionsView server={server} focus={focus} />
      <h3>
        行のバージョン{" "}
        <small>
          左端が B+Tree のレコード。右へ、undo ログレコードから作れる古いバージョン。ID
          は、バージョンを書いたトランザクション
        </small>
      </h3>
      <ul className="mvcc-rows">
        {ROWS.map((row) => (
          <RowView key={row} server={server} focus={focus} row={row} />
        ))}
      </ul>
      <ViewsView server={server} focus={focus} />
      <HistoryView server={server} focus={focus} />
    </div>
  );
}
