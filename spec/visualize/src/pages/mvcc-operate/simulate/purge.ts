import { visits } from "../../operate/simulate/trace";
import { copyForPurge, makeView } from "../read-view";
import { PURGE_THREADS } from "../scale";
import { activeIds, historyOf, purgeQueueOf, type UndoLog, type UndoRecord } from "../server";
import { recordText } from "./change";
import type { Trace } from "./trace";

type Ended = UndoLog & { number: number };
type Given = { log: Ended; record: UndoRecord };

/** Decides the threads of the round by the History List, and by the work of the server since the round before. */
function decideThreads(trace: Trace): void {
  const { purgeThreads: before, purgeHistory, isActive } = trace.server;
  const isFirst = purgeHistory === undefined;
  const length = historyOf(trace.server).length;
  const isLonger = length > (purgeHistory ?? 0);
  const wanted = isLonger ? before + 1 : isActive ? before - 1 : before;
  const threads = Math.min(Math.max(wanted, 1), PURGE_THREADS);
  trace.set({ purgeThreads: threads, purgeHistory: length, isActive: false });
  const since = isFirst ? "これまでに" : "前の回の後に";
  const decided = isLonger
    ? threads > before
      ? `使うスレッドを 1 本増やして、${threads} 本にする`
      : `使うスレッドは設定の数の ${PURGE_THREADS} 本に達しているので、増やさない`
    : !isActive
      ? `${since}サーバーに処理が無かったので、使うスレッドは ${threads} 本のまま`
      : threads < before
        ? `${since}サーバーに処理があったので、使うスレッドを 1 本減らして、${threads} 本にする`
        : `${since}サーバーに処理があったが、使うスレッドは 1 本なので、減らさない`;
  trace.show({
    text: "この回に使うスレッドの数を決める",
    note:
      (isFirst ? `最初の回は、設定の数の ${PURGE_THREADS} 本から増減し、History List の長さを 0 件と比べる。` : "") +
      `History List の undo ログは ${length} 件で、${isFirst ? "0 件" : `前の回を始めたときの ${purgeHistory} 件`}より${isLonger ? "多い" : "多くない"}。${decided}`,
    rules: [
      { rule: "adjust-threads", part: isLonger ? "rows.1" : isActive ? "rows.2" : undefined },
      ...(isLonger || isFirst ? [{ rule: "purge-threads-default", part: "rows.それより多い" }] : []),
    ],
    focus: { isThreads: true },
  });
}

function copyOldestView(trace: Trace): void {
  const { viewOrder, sessions, counter } = trace.server;
  const [oldest] = viewOrder;
  const view = oldest === undefined ? undefined : sessions[oldest]?.view;
  const purgeView = view === undefined ? makeView(0, activeIds(trace.server), counter) : copyForPurge(view);
  trace.set({ purgeView });
  const source =
    view === undefined
      ? "開いている Read View が無いので、今の時点の Read View を作る"
      : `${oldest} の Read View をコピーする` +
        (view.creator === 0 ? "" : `。作ったトランザクションの ID ${view.creator} も、進行中の ID の一覧に入れる`);
  trace.show({
    path: visits("purge-round", "copy-view"),
    text: "パージ用の Read View を作る",
    note: `${source}。トランザクション番号の下限は ${purgeView.numberLimit} になる`,
    rules:
      view === undefined
        ? [{ rule: "purge-view-without-open-view" }]
        : [{ rule: "purge-view" }, ...(view.creator === 0 ? [] : [{ rule: "purge-view-creator" }])],
    focus: { views: oldest === undefined ? ["purge"] : [oldest, "purge"] },
  });
}

/** Whether the coordinator gives the record to a worker. It does not look at what the first one of an undo log is. */
const isGiven = ({ kind }: UndoRecord, at: number): boolean => at === 0 || kind === "delete";

/** What the coordinator does with the rollback segment after it has read the undo log. */
function requeueText(trace: Trace, { segment, number }: Ended): { hasNext: boolean; text: string } {
  const next = historyOf(trace.server, segment).find((other) => other.number > number);
  return next === undefined
    ? { hasNext: false, text: "History List に次の undo ログが無いので、列に戻さない" }
    : { hasNext: true, text: `次に古いトランザクション番号 ${next.number} で、列に戻す` };
}

/** Reads the oldest undo log of the first rollback segment of the queue, until the limit stops it. */
function collect(trace: Trace): { read: Ended[]; given: Given[] } {
  const { numberLimit } = trace.server.purgeView;
  const history = historyOf(trace.server);
  const read: Ended[] = [];
  const given: Given[] = [];
  for (;;) {
    const [head] = purgeQueueOf(trace.server);
    const log = history.find(({ number }) => number === head?.number);
    if (log === undefined || log.number >= numberLimit) break;
    const { number, by, segment, hasDeleteMark, records } = log;
    const taken = hasDeleteMark ? records.filter(isGiven) : [];
    given.push(...taken.map((record) => ({ log, record })));
    const { hasNext, text } = requeueText(trace, log);
    trace.show({
      path: read.length === 0 ? visits("purge-round", "collect") : [],
      text: `トランザクション番号 ${number} の undo ログを読む`,
      note:
        `列の先頭は、undo テーブルスペース ${segment + 1} のロールバックセグメント。` +
        (hasDeleteMark
          ? `トランザクション ${by} の undo ログから、${taken.length === 0 ? "集める undo ログレコードは無い" : `undo ログレコード ${taken.map(({ no }) => no).join(" と ")} を集める`}`
          : `トランザクション ${by} の undo ログは、削除マークを含むかの印が 0。undo ログレコードを読まずに、次の undo ログへ進む`) +
        `。読み終えたら、${text}`,
      rules: [
        { rule: "purge-order" },
        { rule: "read-oldest" },
        ...(hasDeleteMark ? [{ rule: "records-to-purge" }] : [{ rule: "skip-log-without-delete-mark" }]),
        { rule: "requeue", part: hasNext ? "otherwise" : "cases.1" },
      ],
      focus: { logs: [by], isQueueHead: true },
    });
    trace.set({ purgeNext: number + 1 });
    read.push(log);
  }
  const stopped = history[read.length];
  if (stopped !== undefined || read.length === 0) {
    trace.show({
      path: read.length === 0 ? visits("purge-round", "collect") : [],
      text:
        stopped === undefined
          ? "読む undo ログが無い"
          : `トランザクション番号 ${stopped.number} の undo ログには進まない`,
      note:
        stopped === undefined
          ? "History List が空"
          : `${stopped.number} は、トランザクション番号の下限 ${numberLimit} 以上。この変更が見えない Read View が残っていて、変更前のバージョンを読むことがある`,
      rules: stopped === undefined ? [] : [{ rule: "purge-limit" }],
      focus: { views: ["purge"], logs: stopped === undefined ? [] : [stopped.by], isQueueHead: stopped !== undefined },
    });
  }
  return { read, given };
}

/** What a worker does with one undo log record. Returns whether it removed the row. */
function handle(trace: Trace, { log: { by }, record: { no, kind, row } }: Given, isFirst: boolean): boolean {
  const now = trace.server.rows[row];
  const path = isFirst ? visits("purge-round", "remove") : [];
  if (kind !== "delete") {
    trace.show({
      path,
      text: `トランザクション ${by} の undo ログレコード ${no} では、何もしない`,
      note: `種類は「${recordText[kind]}」。パージで消すレコードは無い`,
      rules: [{ rule: "worker-does-nothing" }, { rule: "needs-purge" }],
      focus: { logs: [by] },
    });
    return false;
  }
  const isPointed = now?.pointer.kind === "update" && now.pointer.by === by && now.pointer.no === no;
  if (isPointed) trace.set({ rows: { ...trace.server.rows, [row]: undefined } });
  trace.show({
    path: [...path, ...visits("purge-delete-mark", "clustered")],
    text: isPointed ? `行 ${row} のレコードを消す` : `行 ${row} のレコードは消さない`,
    note: isPointed
      ? `ロールバックポインタが、トランザクション ${by} の undo ログレコード ${no} を指している。削除マークを付けた後に、だれも変えていない`
      : now === undefined
        ? "レコードは、もう無い"
        : `ロールバックポインタが、トランザクション ${by} の undo ログレコード ${no} を指していない。削除マークを付けた後に、行が変わった`,
    rules: [{ rule: "clustered-removable", part: isPointed ? "cases.1" : "otherwise" }, { rule: "worker-removes" }],
    focus: { versions: now === undefined || isPointed ? [] : [{ row, at: 0 }], logs: [by] },
  });
  return isPointed;
}

function removeFromHistory(trace: Trace, read: Ended[]): void {
  trace.set({ logs: trace.server.logs.filter((log) => !read.some(({ number }) => number === log.number)) });
  const position =
    historyOf(trace.server).length === 0 ? (read.at(-1)?.number ?? 0) + 1 : trace.server.purgeView.numberLimit;
  trace.show({
    path: visits("purge-round", "is-truncate-round:yes", "truncate-history"),
    text:
      read.length === 0 ? "History List から外す undo ログは無い" : "処理の済んだ undo ログを、History List から外す",
    note:
      read.length === 0
        ? "処理を済ませた undo ログが無い"
        : `処理を済ませた位置のトランザクション番号は ${position}。トランザクション番号がこれより小さい undo ログを外す`,
    rules:
      read.length === 0
        ? []
        : [
            { rule: "truncate-at-position" },
            { rule: "position-limit" },
            { rule: "truncate-history", part: "rows.位置より小さい" },
          ],
  });
}

/** One round of the purge, which reads every undo log that it may. */
export function purge(trace: Trace): void {
  decideThreads(trace);
  copyOldestView(trace);
  const { read, given } = collect(trace);
  trace.show({
    path: visits("purge-round", "distribute", ...(given.length === 0 ? ["remove"] : [])),
    text:
      given.length === 0
        ? "ワーカーに配る undo ログレコードは無い"
        : `集めた undo ログレコードを、この回に使う ${trace.server.purgeThreads} 本のスレッドに分ける`,
    note: given
      .map(({ log: { by }, record: { no } }) => `トランザクション ${by} の undo ログレコード ${no}`)
      .join("、"),
    rules: given.length === 0 ? [] : [{ rule: "collect" }, { rule: "coordinator-removes" }],
    focus: { logs: given.map(({ log: { by } }) => by) },
  });
  const removed = given.filter((one, at) => handle(trace, one, at === 0)).length;
  removeFromHistory(trace, read);
  trace.end(`${read.length} 件の undo ログを読み終え、${removed} 件のレコードを消した`);
}
