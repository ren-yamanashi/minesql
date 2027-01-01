import { KIND_TEXTS } from "./controls";
import { PagesView } from "./pages-view";
import { INDEXES, memoryText } from "./scale";
import { type Entry, entryText, orderText, type Result, resultOf, type Server, type Thread } from "./server";
import { type EntryMemory, entriesIn, KIB, memoryOf } from "./simulate/memory";
import type { Judgement } from "./simulate/space";
import type { Focus } from "./simulate/trace";
import "../operate/tree-view.css";
import "./server-view.css";

type Props = { server: Server; focus: Focus };

const classOf = (...names: (string | false | undefined)[]): string => names.filter(Boolean).join(" ");
const isAt = (focus: Focus, part: NonNullable<Focus["parts"]>[number]): boolean => focus.parts?.includes(part) ?? false;

const inKib = (bytes: number): string => memoryText(bytes / KIB);

/** How the size of the memory of the entries comes from the share, by the row of the rule. */
function sizeText({ share, buffer, size, row }: EntryMemory): string {
  if (row === "otherwise") return `${inKib(share)} − ${inKib(buffer)} = ${inKib(size)}`;
  return row === "cases.1"
    ? `${inKib(size)} (割った値が、ページの大きさより小さいので、ページの大きさにする)`
    : `${inKib(size)} (割った値が、入出力のバッファの 2 倍の ${inKib(buffer * 2)} より小さいので、引かない)`;
}

function SettingsView({ server: { settings, threads, kind }, focus }: Props) {
  const memory = memoryOf(kind, settings);
  return (
    <section>
      <h3>設定</h3>
      <ul className={classOf("ddl-build-settings", isAt(focus, "settings") && "is-focused")}>
        <li>
          ページを埋める割合: <strong>{settings.fill}%</strong> <small>既定は 100%</small>
        </li>
        <li>
          スレッドの数: <strong>{threads.length}</strong>{" "}
          <small>{kind === "same order" ? "順序を保つため、走査は 1 つ" : "構築のスレッドの既定は 4"}</small>
        </li>
        <li>
          構築に使うメモリの大きさ: <strong>{memoryText(settings.memory)}</strong> <small>既定は 1 MiB</small>
        </li>
        <li>
          割った値:{" "}
          <strong>
            {memoryText(settings.memory)} / (スレッド {threads.length} × インデックス {INDEXES}) = {inKib(memory.share)}
          </strong>
        </li>
        <li>
          一時ファイルへの入出力のバッファ: <strong>{inKib(memory.buffer)}</strong>
        </li>
        <li>
          エントリーを集めるメモリ 1 つの大きさ: <strong>{sizeText(memory)}</strong>{" "}
          <small>
            {settings.size} バイトのエントリーが {entriesIn(kind, settings)} 件入る
          </small>
        </li>
        <li>
          一時ファイルのディレクトリ: <strong>指定しない</strong> <small>サーバーの一時ディレクトリに置く</small>
        </li>
      </ul>
    </section>
  );
}

function Entries({ entries, kind }: { entries: readonly Entry[]; kind: Server["kind"] }) {
  return entries.map((entry) => (
    <span key={entry.key} title={entryText(kind, entry)}>
      {orderText(kind, entry)}
    </span>
  ));
}

function ThreadView({ thread, no, server: { kind, settings }, focus }: Props & { thread: Thread; no: number }) {
  const { range, read, memory, runs } = thread;
  const filled = runs.filter((run) => run.length > 0);
  return (
    <div className="ddl-build-thread">
      <h4>スレッド {no}</h4>
      <div>
        <small>走査する行 (id と c)</small>
        <p className="ddl-build-rows">
          {range.map(({ key, value }, at) => (
            <span key={key} className={classOf(at < read && "is-read")}>
              {key}
              <small>{value}</small>
            </span>
          ))}
        </p>
      </div>
      <div className={classOf(isAt(focus, "memory") && "is-focused")}>
        <small>メモリ ({entriesIn(kind, settings)} 件分)</small>
        <p className="ddl-build-entries">
          <Entries entries={memory} kind={kind} />
          {memory.length === 0 && <em>空</em>}
        </p>
      </div>
      <div className={classOf(isAt(focus, "file") && "is-focused")}>
        <small>一時ファイル</small>
        <div className="ddl-build-runs">
          {filled.map((run) => (
            <p key={run[0].key} className="ddl-build-entries is-run">
              <Entries entries={run} kind={kind} />
            </p>
          ))}
          {filled.length === 0 && <em>{kind === "same order" ? "使わない" : "空"}</em>}
        </div>
      </div>
    </div>
  );
}

const ROWS_OF_RULE: Record<Judgement["row"], string> = {
  "cases.1": "空きが足りない → 次のページに移る",
  "cases.2": "2 件そろっていない → このページに入れる",
  "cases.3": "空けておく量を下回る → 次のページに移る",
  otherwise: "どれにも当てはまらない → このページに入れる",
};

function JudgementView({ judged }: { judged?: Judgement }) {
  const left = judged && judged.free - judged.size - judged.slots;
  return (
    <section className="ddl-build-judgement">
      <h3>{judged === undefined ? "レコードを入れるときの計算" : `ページ ${judged.page} に入れるときの計算`}</h3>
      {judged === undefined || left === undefined ? (
        <p className="is-none">この時点では、レコードを入れない</p>
      ) : (
        <>
          <p>
            今の空き {judged.free} − レコード {judged.size} − スロットの増える分 {judged.slots} ={" "}
            <strong>{left < 0 ? `${left} (足りない)` : left}</strong> バイト
          </p>
          <p>
            空けておく量 <strong>{judged.reserved}</strong> バイト
          </p>
          <p>
            <strong>{ROWS_OF_RULE[judged.row]}</strong>
          </p>
        </>
      )}
    </section>
  );
}

function Writes({ server: { pages, root, redo }, focus }: Props) {
  const listed = [...pages, root].filter(({ state }) => state === "in flush list");
  const allocated = redo.flatMap((log) => (log.kind === "page" ? [log.no] : []));
  const logs = [
    ...(allocated.length > 0 ? [`ページの割り当て (${allocated.join("、")})`] : []),
    ...(redo.length > allocated.length ? ["一括ロードの印"] : []),
  ];
  return (
    <section>
      <h3>書き出し</h3>
      <p className={classOf(isAt(focus, "flush list") && "is-focused")}>
        <small>フラッシュリストのページ</small> {listed.map(({ no }) => no).join("、") || "無い"}
      </p>
      <p className={classOf(isAt(focus, "redo") && "is-focused")}>
        <small>redo ログ</small> {logs.join("、") || "無い"}
      </p>
    </section>
  );
}

function ResultRow({ name, result }: { name: string; result: Result }) {
  const { kind, settings, levels } = result;
  return (
    <tr>
      <th>{name}</th>
      <td>{KIND_TEXTS[kind]}</td>
      <td>{settings.fill}%</td>
      <td>{settings.size} バイト</td>
      <td>{levels.length}</td>
      <td>{levels.reduce((sum, count) => sum + count, 0)}</td>
      <td>{levels.toReversed().join("、")}</td>
    </tr>
  );
}

function Comparison({ server }: { server: Server }) {
  const now = resultOf(server);
  const { previous } = server;
  return (
    <section>
      <h3>できた B+Tree を比べる</h3>
      <table>
        <thead>
          <tr>
            <th aria-label="どの構築か" />
            <th>作るもの</th>
            <th>割合</th>
            <th>レコード</th>
            <th>レベルの数</th>
            <th>ページの数</th>
            <th>レベルごとのページの数 (ルートから)</th>
          </tr>
        </thead>
        <tbody>
          {previous !== undefined && <ResultRow name="前" result={previous} />}
          {now !== undefined && <ResultRow name="今" result={now} />}
          {previous === undefined && now === undefined && (
            <tr>
              <td colSpan={7} className="is-none">
                作り終えた B+Tree は、まだ無い
              </td>
            </tr>
          )}
        </tbody>
      </table>
    </section>
  );
}

/** The threads that sort the entries over the B+Tree that the bulk load makes of them. */
export function ServerView({ server, focus = {}, judged }: { server: Server; focus?: Focus; judged?: Judgement }) {
  return (
    <div className="ddl-build-server">
      <SettingsView server={server} focus={focus} />
      <section>
        <h3>走査と並べ替え</h3>
        {server.threads.map((thread, at) => (
          <ThreadView key={thread.range[0].key} thread={thread} no={at + 1} server={server} focus={focus} />
        ))}
      </section>
      <section>
        <h3>作る B+Tree</h3>
        <PagesView server={server} focus={focus} />
      </section>
      <div className="ddl-build-columns">
        <JudgementView judged={judged} />
        <Writes server={server} focus={focus} />
      </div>
      <Comparison server={server} />
    </div>
  );
}
