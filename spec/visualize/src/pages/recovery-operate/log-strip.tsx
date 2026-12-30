import { CELL, LEFT, ROW_TOPS, STRIP_HEIGHT, type Strip, WIDTH, xOfLsn } from "./place";
import { type LogRecord, pageThen } from "./server";

/** What the redo log record changes, in as few letters as a cell has room for. */
export function shortText({ change }: LogRecord): string {
  switch (change?.kind) {
    case "undo-record":
      return `前 ${change.record.row}=${change.record.old.value}`;
    case "row":
      return `${change.row}=${change.to.value}`;
    case "undo-end":
      return "取っておく";
    case "history":
      return "History";
    default:
      return "区切り";
  }
}

export function longText(record: LogRecord): string {
  const { change, page, start } = record;
  const place = page === undefined ? "" : `${pageThen(page, "の変更")}。`;
  switch (change?.kind) {
    case "undo-record":
      return `LSN ${start}: ${place}行 ${change.record.row} の変更前の値 ${change.record.old.value} を書く`;
    case "row":
      return `LSN ${start}: ${place}行 ${change.row} を ${change.to.value} にする`;
    case "undo-end":
      return `LSN ${start}: ${place}undo ログの状態を「取っておく」にする`;
    case "history":
      return `LSN ${start}: ${place}History List を書き換える`;
    default:
      return `LSN ${start}: mini-transaction の終わりの区切り`;
  }
}

type CellsProps = { strip: Strip; records: readonly LogRecord[]; y: number };

/** The records at the places of their LSN. Those of one mini-transaction touch each other. */
export function Records({ strip, records, y }: CellsProps) {
  return records.map((record) => {
    const x = xOfLsn(strip, record.start);
    const isEnd = record.isAlone || record.page === undefined;
    return (
      <g key={record.start} className={`recovery-record is-by-${record.by}`}>
        <title>{longText(record)}</title>
        <rect x={x} y={y} width={isEnd ? CELL - 5 : CELL} height={STRIP_HEIGHT} />
        <text className="recovery-record-by is-middle" x={x + (CELL - 5) / 2} y={y + 16}>
          T{record.by}
        </text>
        <text className="recovery-small is-middle" x={x + (CELL - 5) / 2} y={y + 32}>
          {shortText(record)}
        </text>
        <text className="recovery-lsn" x={x} y={y + STRIP_HEIGHT + 11}>
          {record.start}
        </text>
      </g>
    );
  });
}

/** Says at the left end of the strip how many older records it leaves out. */
export function Omitted({ count, y }: { count: number; y: number }) {
  if (count === 0) return null;
  return (
    <text className="recovery-small is-right" x={LEFT - 10} y={y + STRIP_HEIGHT + 11}>
      ← 古い {count} 個は省略
    </text>
  );
}

type MarkProps = { x: number; y: number; text: string; isAbove: boolean };

function Mark({ x, y, text, isAbove }: MarkProps) {
  const isRight = x > LEFT + (WIDTH - LEFT) * 0.75;
  const end = isAbove ? y - 13 : y + STRIP_HEIGHT + 28;
  return (
    <g className={`recovery-mark ${isAbove ? "is-checkpoint" : "is-synced"}`}>
      <path d={isAbove ? `M${x} ${end} V${y + STRIP_HEIGHT}` : `M${x} ${y} V${end}`} />
      <text className={isRight ? "is-right" : undefined} x={x + (isRight ? -6 : 6)} y={isAbove ? end + 7 : end}>
        {text}
      </text>
    </g>
  );
}

type Props = { strip: Strip; checkpoint: number; synced: number; focused: { redo: boolean; checkpoint: boolean } };

/** The redo log files, with where the checkpoint is and where the synchronized part ends. */
export function RedoStrip({ strip, checkpoint, synced, focused }: Props) {
  const y = ROW_TOPS.redo;
  const isOut = checkpoint < strip.first;
  const x = isOut ? LEFT : xOfLsn(strip, checkpoint);
  const isSyncedOut = synced < strip.first;
  return (
    <g className="recovery-strip">
      {focused.redo && (
        <rect
          className="recovery-focus"
          x={LEFT - 6}
          y={y - 4}
          width={WIDTH - LEFT + 2}
          height={STRIP_HEIGHT + 20}
          rx="6"
        />
      )}
      <line className="recovery-base" x1={LEFT} x2={WIDTH - 6} y1={y + STRIP_HEIGHT} y2={y + STRIP_HEIGHT} />
      <Records strip={strip} records={strip.synced} y={y} />
      <Omitted count={strip.left.synced} y={y} />
      <g className={focused.checkpoint ? "is-focused" : undefined}>
        <Mark x={x} y={y} text={`${isOut ? "← " : ""}チェックポイントの LSN ${checkpoint}`} isAbove />
      </g>
      <g className={focused.redo ? "is-focused" : undefined}>
        <Mark
          x={isSyncedOut ? LEFT : xOfLsn(strip, synced)}
          y={y}
          text={`${isSyncedOut ? "← " : ""}同期が済んだ LSN ${synced}`}
          isAbove={false}
        />
      </g>
    </g>
  );
}
