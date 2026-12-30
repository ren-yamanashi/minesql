import { visits } from "../../operate/simulate/trace";
import { judge, makeView, type ReadView } from "../read-view";
import type { RowId, SessionId } from "../scale";
import { activeIds, previousOf, recordAt, type Version } from "../server";
import { recordText } from "./change";
import type { Trace } from "./trace";

/** The Read View of the session, which it makes when it has none. */
function viewFor(trace: Trace, by: SessionId): ReadView {
  const { view: open, id, level } = trace.transactionOf(by);
  if (open !== undefined) return open;
  const view = makeView(id, activeIds(trace.server), trace.server.counter);
  trace.setTransaction(by, { view });
  trace.set({ viewOrder: [...trace.server.viewOrder, by] });
  const active =
    view.active.length === 0 ? "ほかに進行中の ID は無い" : `ほかに進行中の ID は ${view.active.join(" と ")}`;
  trace.show({
    text: `セッション ${by} の Read View を作る`,
    note: `次に払い出す ID は ${view.hiddenFrom} で、${active}。この 2 つを、今の時点の値のまま持つ`,
    rules: [
      { rule: "view-creation", part: `rows.${level}` },
      { rule: "copy-ids" },
      ...(id === 0 ? [] : [{ rule: "creator-not-in-list" }]),
    ],
    focus: { views: [by], sessions: [by] },
  });
  return view;
}

/** The version before one that the view does not see, or nothing where the row was not there yet. */
function goBack(trace: Trace, by: SessionId, row: RowId, version: Version, at: number): Version | undefined {
  if (version.pointer.kind === "insert") {
    trace.show({
      path: visits("consistent-read", "previous", "has-previous:no", "absent"),
      note: "ロールバックポインタが、挿入 undo ログを指している。undo ログレコードを読まずに、1 つ前のバージョンは無いと決まる",
      rules: [{ rule: "insert-pointer-ends" }, { rule: "insert-has-no-previous" }],
      focus: { versions: [{ row, at }], views: [by] },
    });
    return undefined;
  }
  const record = recordAt(trace.server, version.pointer);
  if (record?.old === undefined) throw new Error(`the purge took a version of the row ${row} that a Read View needs`);
  const previous = previousOf(version, record.old);
  trace.show({
    path: visits("consistent-read", "previous", "has-previous:yes"),
    text: "undo ログレコードから、1 つ前のバージョンを作る",
    note: `トランザクション ${version.by} の undo ログの、番号 ${record.no} を読む。種類は「${recordText[record.kind]}」。1 つ前のバージョンは、値 ${previous.value} で、トランザクション ID は ${previous.by}`,
    rules: [
      { rule: "previous-version", part: `rows.${recordText[record.kind]}` },
      { rule: "previous-version-from-copy" },
      { rule: "restore-system-columns" },
    ],
    focus: { versions: [{ row, at: at + 1 }], views: [by], logs: [version.by] },
  });
  return previous;
}

/** Goes back from the newest version to one that the view sees, and returns it. */
function choose(trace: Trace, by: SessionId, row: RowId, view: ReadView): Version | undefined {
  let version = trace.server.rows[row];
  if (version === undefined) {
    trace.show({ path: visits("consistent-read", "read"), note: `主キー ${row} のレコードは無い` });
    return undefined;
  }
  for (let at = 0; version !== undefined; at += 1) {
    const { isVisible, part, why } = judge(view, version.by);
    trace.show({
      path: visits("consistent-read", ...(at === 0 ? ["read"] : []), `is-visible:${isVisible ? "yes" : "no"}`),
      text: `トランザクション ${version.by} が書いたバージョンが、見えるかを判定する`,
      note: `${isVisible ? "見える" : "見えない"}。${version.by} は、${why}`,
      rules: [{ rule: "visibility", part }],
      focus: { versions: [{ row, at }], views: [by] },
    });
    if (isVisible) {
      trace.show({
        path: visits("consistent-read", "return"),
        text: version.isDeleted
          ? "選んだバージョンに削除マークが付いているので、行を返さない"
          : `値 ${version.value} のバージョンを返す`,
        rules: version.isDeleted ? [{ rule: "skip-delete-marked" }] : [],
        focus: { versions: [{ row, at }] },
      });
      return version.isDeleted ? undefined : version;
    }
    version = goBack(trace, by, row, version, at);
  }
  return undefined;
}

/** A Consistent Read of one row by its primary key. */
export function readRow(trace: Trace, by: SessionId, row: RowId): void {
  const chosen = choose(trace, by, row, viewFor(trace, by));
  if (trace.transactionOf(by).level === "READ COMMITTED") {
    trace.closeView(by);
    trace.show({
      text: `ステートメントの終わりに、セッション ${by} の Read View を閉じる`,
      note: "次の Consistent Read では、その時点の Read View を新しく作る",
      rules: [{ rule: "close-view-at-statement-end" }],
      focus: { sessions: [by] },
    });
  }
  trace.end(chosen === undefined ? `行 ${row} は返らない` : `行 ${row} の値 ${chosen.value} が返る`);
}
