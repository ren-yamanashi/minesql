import { ActiveListView, CounterView, ViewsView } from "./list-view";
import { type Name, NAMES, ROWS } from "./scale";
import { BEGINS, type Ending, type EndStep, type Server } from "./server";
import type { Focus } from "./simulate/trace";
import { TransactionsView } from "./transactions-view";
import "./server-view.css";

const STEPS: Record<EndStep, string> = {
  undo: "変更を戻す",
  "write-undo-state": "undo ログの状態を書き換える",
  "commit-mini-transaction": "mini-transaction をコミットする",
  "leave-ids": "ID の配列から外す",
  "close-view": "Read View を閉じる",
  "leave-table": "ID から引く表から外す",
  "leave-table-and-numbers": "ID から引く表と番号の一覧から外す",
  "release-locks": "行ロックを解放する",
  "dispose-insert-undo": "挿入 undo ログを片付ける",
  "sync-redo": "redo ログを同期する",
  "back-to-not-started": "未開始に戻す",
};

/** What holds of a commit from the step on. */
const REACHED: Partial<Record<EndStep, string>> = {
  "commit-mini-transaction": "ファイル上でコミットが成り立つ",
  "sync-redo": "コミットが永続になる",
};

function EndingView({ name, ending, isFocused }: { name: Name; ending: Ending; isFocused: boolean }) {
  const { kind, begin, steps, done } = ending;
  return (
    <div className={`trx-ending is-by-${name}${isFocused ? " is-focused" : ""}`}>
      <h4>
        {name} の{kind === "commit" ? "コミット" : "ロールバック"}
        {begin !== undefined && <small> {BEGINS[begin]} の前</small>}
      </h4>
      <ol>
        {steps.map((step, at) => (
          <li key={step} className={at < done ? "is-done" : undefined}>
            {STEPS[step]}
            {kind === "commit" && REACHED[step] !== undefined && <em>{REACHED[step]}</em>}
          </li>
        ))}
      </ol>
    </div>
  );
}

function RowsView({ server: { rows } }: { server: Server }) {
  return (
    <section>
      <h3>
        行の最も新しいバージョン <small>ID は、バージョンを書いたトランザクション</small>
      </h3>
      <ul className="trx-rows">
        {ROWS.map((row) => {
          const [{ value, by }] = rows[row];
          return (
            <li key={row}>
              行 {row} <b>{value}</b> (ID {by})
            </li>
          );
        })}
      </ul>
    </section>
  );
}

/** The transactions over the counter, the list and the Read Views, with the steps of each end on the right. */
export function ServerView({ server, focus = {} }: { server: Server; focus?: Focus }) {
  const endings = NAMES.flatMap((name) => {
    const { ending } = server.transactions[name];
    return ending === undefined ? [] : [{ name, ending }];
  });
  return (
    <div className="trx-server">
      <TransactionsView server={server} focus={focus} />
      <div className="trx-lower">
        <div>
          <CounterView server={server} focus={focus} />
          <ActiveListView server={server} focus={focus} />
          <ViewsView server={server} focus={focus} />
          <RowsView server={server} />
        </div>
        <section>
          <h3>終わりのステップ</h3>
          {endings.length === 0 && <p className="trx-none">コミットかロールバックを始めると、ステップがここに並ぶ</p>}
          {endings.map(({ name, ending }) => (
            <EndingView key={name} name={name} ending={ending} isFocused={focus.endings?.includes(name) ?? false} />
          ))}
        </section>
      </div>
    </div>
  );
}
