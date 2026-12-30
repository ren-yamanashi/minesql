import { colorOf, focusClass, pointerText } from "./appearance";
import { PAGE_CELLS, type SegmentId } from "./scale";
import {
  activeOf,
  type Cell,
  isHeader,
  type LogState,
  type Server,
  type UndoLog,
  type UndoPage,
  type UndoRecord,
} from "./server";
import type { Focus } from "./simulate/trace";

type SegmentProps = { server: Server; id: SegmentId; focus: Focus };

const KIND_TEXT = { insert: "挿入 undo ログ", update: "更新 undo ログ" };
const STATE_TEXT: Record<LogState, string> = {
  active: "進行中",
  kept: "取っておく",
  "to-free": "解放する",
  "to-purge": "パージを待つ",
};
const RECORD_TEXT = {
  insert: "挿入",
  update: "更新",
  "update-deleted": "削除マークつきの更新",
  delete: "削除マーク",
};

/** What the row was, struck out where it had a delete mark. */
function OldText({ record: { old } }: { record: UndoRecord }) {
  if (old === undefined) return null;
  if (old.value === undefined) return old.isDeleted ? <span>前 削除マークつき</span> : null;
  return <span>前 {old.isDeleted ? <del>{old.value}</del> : old.value}</span>;
}

/** The class of the undo log record by where its transaction stands: undone, or of the statement in progress. */
function stateOf(server: Server, writer: number, { no }: UndoRecord): string {
  const transaction = activeOf(server, writer);
  if (transaction === undefined || no < transaction.savepoint) return "";
  return no >= transaction.next ? " is-undone" : " is-current";
}

type CellProps = SegmentProps & { page: number; at: number; cell: Cell; writer: number };

function CellView({ server, id, page, at, cell, writer, focus }: CellProps) {
  if (isHeader(cell)) {
    return (
      <li className={`undo-cell is-header ${colorOf(server, writer)}`}>
        <b>ヘッダー</b>
        <span>ID {cell.by}</span>
        {cell.number !== undefined && <span>トランザクション番号 {cell.number}</span>}
      </li>
    );
  }
  const isFocused = focus.records?.some((one) => one.segment === id && one.page === page && one.at === at) ?? false;
  return (
    <li className={`undo-cell ${colorOf(server, writer)}${stateOf(server, writer, cell)}${focusClass(isFocused)}`}>
      <b>番号 {cell.no}</b>
      <span>行 {cell.row}</span>
      <span>{RECORD_TEXT[cell.kind]}</span>
      <OldText record={cell} />
    </li>
  );
}

/** The transaction that wrote each cell, which is that of the header before it in the undo log. */
function writersOf(pages: readonly UndoPage[]): number[][] {
  let writer = 0;
  return pages.map(({ cells }) =>
    cells.map((cell) => {
      if (isHeader(cell)) writer = cell.by;
      return writer;
    }),
  );
}

function LogView({ log, ...props }: SegmentProps & { log: UndoLog }) {
  const writers = writersOf(log.pages);
  return (
    <div className="undo-log">
      <p>
        <strong>{KIND_TEXT[log.kind]}</strong> ({STATE_TEXT[log.state]})
      </p>
      {log.pages.map(({ number, cells }, index) => (
        <div key={number} className="undo-page">
          <p>
            ページ {props.id + 1}-{number}
          </p>
          <ol>
            {Array.from({ length: PAGE_CELLS }, (_, at) => {
              const cell = cells[at];
              if (cell === undefined) return <li key={at} className="undo-cell is-free" />;
              return <CellView key={at} {...props} page={number} at={at} cell={cell} writer={writers[index][at]} />;
            })}
          </ol>
        </div>
      ))}
    </div>
  );
}

/** One rollback segment: its slots with their undo logs, its History List, and the undo logs without a slot. */
export function SegmentView(props: SegmentProps) {
  const { server, id, focus } = props;
  const { slots, history, waiting } = server.segments[id];
  return (
    <section className="undo-segment">
      <h3>undo テーブルスペース {id + 1} のロールバックセグメント</h3>
      {slots.map((log, slot) => {
        const isFocused = focus.slots?.some((one) => one.segment === id && one.slot === slot) ?? false;
        return (
          <div key={slot} className={`undo-slot${focusClass(isFocused)}`}>
            <h4>スロット {slot + 1}</h4>
            {log === undefined ? <p className="undo-note">空き</p> : <LogView {...props} log={log} />}
          </div>
        );
      })}
      <div className={`undo-history${focusClass(focus.histories?.includes(id) ?? false)}`}>
        <h4>
          History List <small>新しい順。番号はトランザクション番号</small>
        </h4>
        {history.length === 0 ? (
          <p className="undo-note">空</p>
        ) : (
          <ol>
            {history.map(({ by, number, page, at }) => (
              <li key={number}>
                番号 {number} (ID {by}) → {pointerText({ segment: id, page, at })}
              </li>
            ))}
          </ol>
        )}
      </div>
      {waiting.length > 0 && (
        <div className="undo-waiting">
          <h4>スロットから外れた undo ログ</h4>
          {waiting.map((log) => (
            <LogView key={log.pages[0].number} {...props} log={log} />
          ))}
        </div>
      )}
    </section>
  );
}
