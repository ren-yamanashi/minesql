import { COLUMN, columnOf, PAGE_HEIGHT } from "./place";
import { type Body, type Page, type PageId, type Row, type RowId, type UndoRecord, type UndoState } from "./server";

export const shortNames: Record<PageId, string> = {
  page4: "ページ 4",
  page7: "ページ 7",
  undo1: "undo ページ 1",
  undo2: "undo ページ 2",
  undo3: "undo ページ 3",
  header: "ヘッダー",
};

const stateNames: Record<UndoState, string> = { unused: "undo ログは無い", active: "ACTIVE", kept: "取っておく" };

const PAD = 8;
const INSIDE = COLUMN.width - PAD * 2;

function Rows({ rows, x, y }: { rows: Partial<Record<RowId, Row>>; x: number; y: number }) {
  return Object.entries(rows).map(([id, { value, by }], at) => (
    <g key={id} className={`recovery-row${by === undefined ? "" : ` is-by-${by}`}`}>
      <rect x={x + PAD} y={y + 42 + at * 25} width={INSIDE} height="22" rx="3" />
      <text x={x + PAD + 9} y={y + 57 + at * 25}>
        {id}
      </text>
      <text className="recovery-value" x={x + PAD + 32} y={y + 58 + at * 25}>
        {value}
      </text>
      {by !== undefined && (
        <text className="is-right" x={x + COLUMN.width - PAD - 8} y={y + 57 + at * 25}>
          T{by}
        </text>
      )}
    </g>
  ));
}

type UndoProps = { state: UndoState; records: readonly UndoRecord[]; id: PageId; x: number; y: number };

function Undo({ state, records, id, x, y }: UndoProps) {
  const width = (INSIDE - 4) / 2;
  return (
    <g className={`recovery-undo is-by-${id.slice(-1)} is-${state}`}>
      <text className="recovery-state" x={x + PAD} y={y + 51}>
        {stateNames[state]}
      </text>
      {records.map(({ row, old }, at) => {
        const left = x + PAD + (at % 2) * (width + 4);
        const top = y + 56 + Math.floor(at / 2) * 18;
        return (
          // An undo log has one record for each number, so the number names it
          <g key={at}>
            <title>{`${at + 1} つ目の undo ログレコード: 行 ${row} の変更前の値は ${old.value}`}</title>
            <rect x={left} y={top} width={width} height="16" rx="2" />
            <text className="recovery-small is-middle" x={left + width / 2} y={top + 12}>
              前 {row}={old.value}
            </text>
          </g>
        );
      })}
    </g>
  );
}

function Contents({ id, body, x, y }: { id: PageId; body: Body; x: number; y: number }) {
  if (body.kind === "data") return <Rows rows={body.rows} x={x} y={y} />;
  if (body.kind === "undo") return <Undo id={id} state={body.state} records={body.records} x={x} y={y} />;
  return (
    <g className="recovery-history">
      <text x={x + PAD} y={y + 51}>
        History List
      </text>
      {body.history.length === 0 && (
        <text className="recovery-note" x={x + PAD} y={y + 74}>
          空
        </text>
      )}
      {body.history.map((by, at) => (
        <g key={by} className={`recovery-row is-by-${by}`}>
          <rect x={x + PAD + at * 47} y={y + 60} width="42" height="22" rx="3" />
          <text className="is-middle" x={x + PAD + at * 47 + 21} y={y + 75}>
            T{by}
          </text>
        </g>
      ))}
    </g>
  );
}

type Props = { id: PageId; y: number; page?: Page; isFocused: boolean; isTorn?: boolean; isDirty?: boolean };

/** One page, on the disk or in the buffer pool. Without a page it is the place of one that is not read. */
export function PageCell({ id, y, page, isFocused, isTorn = false, isDirty = false }: Props) {
  const x = columnOf(id);
  const kinds = [isDirty && "is-dirty", isTorn && "is-torn", page === undefined && "is-unread"].filter(Boolean);
  return (
    <g className={["recovery-page", ...kinds].join(" ")}>
      {isFocused && (
        <rect className="recovery-focus" x={x - 3} y={y - 3} width={COLUMN.width + 6} height={PAGE_HEIGHT + 6} rx="7" />
      )}
      <rect className="recovery-frame" x={x} y={y} width={COLUMN.width} height={PAGE_HEIGHT} rx="4" />
      <text className="recovery-page-name" x={x + PAD} y={y + 17}>
        {shortNames[id]}
      </text>
      {page === undefined ? (
        <text className="recovery-note" x={x + PAD} y={y + 51}>
          読み込んでいない
        </text>
      ) : (
        <>
          <text className="recovery-note" x={x + PAD} y={y + 33}>
            Page LSN {page.lsn}
          </text>
          <Contents id={id} body={page.body} x={x} y={y} />
        </>
      )}
      {isTorn && <rect className="recovery-hatch" x={x} y={y} width={COLUMN.width} height={PAGE_HEIGHT} rx="4" />}
      {(isTorn || isDirty) && (
        <text className="recovery-mark-name is-right" x={x + COLUMN.width - PAD} y={y + 17}>
          {isTorn ? "破損" : "ダーティー"}
        </text>
      )}
    </g>
  );
}
