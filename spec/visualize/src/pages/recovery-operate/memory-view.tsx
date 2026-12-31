import { longText, Omitted, Records, shortText } from "./log-strip";
import { PageCell } from "./page-cells";
import { CARD_HEIGHT, COLUMN, columnOf, LEFT, MEMORY, ROW_TOPS, STRIP_HEIGHT, type Strip, WIDTH } from "./place";
import {
  type Copy,
  type HashEntry,
  type Memory,
  PAGES,
  type Transaction,
  type TransactionState,
  undoPageOf,
} from "./server";
import type { Focus } from "./simulate/trace";

const stateNames: Record<TransactionState, string> = {
  idle: "未開始",
  active: "進行中",
  waiting: "同期を待っている",
  committed: "コミット済み",
  restored: "進行中 (復元した)",
  "rolled-back": "戻し終えた",
  ended: "終わっている (作り直さない)",
};

function Card({ transaction: { id, state }, isFocused }: { transaction: Transaction; isFocused: boolean }) {
  const x = columnOf(undoPageOf(id));
  const y = ROW_TOPS.transactions;
  return (
    <g className={`recovery-card is-by-${id} is-${state}`}>
      {isFocused && (
        <rect className="recovery-focus" x={x - 3} y={y - 3} width={COLUMN.width + 6} height={CARD_HEIGHT + 6} rx="8" />
      )}
      <rect className="recovery-frame" x={x} y={y} width={COLUMN.width} height={CARD_HEIGHT} rx="6" />
      <text className="recovery-page-name" x={x + 8} y={y + 19}>
        トランザクション {id}
      </text>
      <text className="recovery-small" x={x + 8} y={y + 36}>
        {stateNames[state]}
      </text>
    </g>
  );
}

/** The chips that a column of the hash has room for. */
const CHIPS = { inRow: 3, rows: 2, width: 50, height: 17, gap: 4 };

function HashColumn({ entries, x, y }: { entries: readonly HashEntry[]; x: number; y: number }) {
  const room = CHIPS.inRow * CHIPS.rows;
  const isOver = entries.length > room;
  const shown = isOver ? entries.slice(1 - room) : entries;
  const cells = [...(isOver ? [undefined] : []), ...shown];
  return cells.map((entry, at) => {
    const left = x + (at % CHIPS.inRow) * (CHIPS.width + CHIPS.gap);
    const top = y + Math.floor(at / CHIPS.inRow) * (CHIPS.height + CHIPS.gap);
    const middle = left + CHIPS.width / 2;
    if (entry === undefined)
      return (
        <text key="over" className="recovery-small is-middle" x={middle} y={top + 13}>
          ほか {entries.length - shown.length}
        </text>
      );
    const { record, fate = "unjudged" } = entry;
    return (
      <g key={record.start} className={`recovery-chip is-by-${record.by} is-${fate}`}>
        <title>{longText(record)}</title>
        <rect x={left} y={top} width={CHIPS.width} height={CHIPS.height} rx="3" />
        <text className="recovery-tiny is-middle" x={middle} y={top + 12}>
          {shortText(record)}
        </text>
      </g>
    );
  });
}

/** What a startup reads into the memory: the copies of the doublewrite file, and then the hash of the redo log records. */
function Work({
  copies,
  hash,
  isFocused,
}: {
  copies: readonly Copy[];
  hash?: readonly HashEntry[];
  isFocused: boolean;
}) {
  const y = ROW_TOPS.work;
  const isEmpty = (hash ?? copies).length === 0;
  return (
    <g>
      {isFocused && (
        <rect className="recovery-focus" x={LEFT - 6} y={y - 5} width={WIDTH - LEFT + 2} height="48" rx="6" />
      )}
      <text className="recovery-name" x="10" y={y + 14}>
        {hash === undefined ? "コピー" : "redo ログの"}
      </text>
      <text className={hash === undefined ? "recovery-note" : "recovery-name"} x="10" y={y + 30}>
        {hash === undefined ? "起動の間だけ" : "ハッシュ"}
      </text>
      {isEmpty && (
        <text className="recovery-note" x={LEFT + 4} y={y + 22}>
          {hash === undefined ? "コピーは無い" : "redo ログレコードは無い"}
        </text>
      )}
      {hash === undefined
        ? copies.map(({ page, content }) => (
            <g key={page} className="recovery-copy">
              <rect x={columnOf(page)} y={y + 4} width={COLUMN.width} height="28" rx="3" />
              <text className="is-middle" x={columnOf(page) + COLUMN.width / 2} y={y + 22}>
                Page LSN {content.lsn}
              </text>
            </g>
          ))
        : PAGES.map((id) => (
            <HashColumn key={id} entries={hash.filter(({ page }) => page === id)} x={columnOf(id)} y={y} />
          ))}
    </g>
  );
}

function LogBuffer({ memory, strip, isFocused }: { memory: Memory; strip: Strip; isFocused: boolean }) {
  const y = ROW_TOPS.log;
  return (
    <g>
      {isFocused && (
        <rect
          className="recovery-focus"
          x={LEFT - 6}
          y={y - 4}
          width={WIDTH - LEFT + 2}
          height={STRIP_HEIGHT + 20}
          rx="6"
        />
      )}
      <text className="recovery-name" x="10" y={y + 18}>
        ログバッファ
      </text>
      <text className="recovery-note" x="10" y={y + 34}>
        同期の前
      </text>
      <line className="recovery-base" x1={LEFT} x2={WIDTH - 6} y1={y + STRIP_HEIGHT} y2={y + STRIP_HEIGHT} />
      {memory.log.length === 0 && (
        <text className="recovery-note" x={LEFT + 4} y={y + 24}>
          空
        </text>
      )}
      <Records strip={strip} records={strip.buffered} y={y} />
      <Omitted count={strip.left.buffered} y={y} />
    </g>
  );
}

/** How the server was started, where the startup did not take the defaults. */
function StartedAs({ memory: { force, isReadOnly } }: { memory: Memory }) {
  const x = columnOf("header");
  const y = ROW_TOPS.transactions;
  return (
    <>
      {force > 0 && (
        <text className="recovery-small" x={x} y={y + 14}>
          リカバリを強制する段階 {force}
        </text>
      )}
      {isReadOnly && (
        <text className="recovery-small" x={x} y={y + 29}>
          読み取り専用の起動
        </text>
      )}
    </>
  );
}

type Props = { memory?: Memory; strip: Strip; focus: Focus };

/** What the server has in the memory, which is empty while it is stopped. */
export function MemoryView({ memory, strip, focus }: Props) {
  if (memory === undefined)
    return (
      <text className="recovery-empty is-middle" x={WIDTH / 2} y={MEMORY.y + MEMORY.height / 2}>
        サーバーは止まっている。メモリには何も無い
      </text>
    );
  const isWorking = memory.copies !== undefined;
  return (
    <>
      <LogBuffer memory={memory} strip={strip} isFocused={focus.parts?.includes("log") ?? false} />
      {isWorking && (
        <Work copies={memory.copies ?? []} hash={memory.hash} isFocused={focus.parts?.includes("work") ?? false} />
      )}
      <text className="recovery-name" x="10" y={ROW_TOPS.buffer + 18}>
        バッファプール
      </text>
      {PAGES.map((id) => (
        <PageCell
          key={id}
          id={id}
          y={ROW_TOPS.buffer}
          page={memory.pages[id]}
          isDirty={memory.pages[id]?.firstLsn !== undefined}
          isFocused={focus.pages?.includes(id) ?? false}
        />
      ))}
      <text className="recovery-name" x="10" y={ROW_TOPS.transactions + 28}>
        トランザクション
      </text>
      {memory.transactions.length === 0 && (
        <text className="recovery-note" x={LEFT + 4} y={ROW_TOPS.transactions + 28}>
          まだ復元していない
        </text>
      )}
      {memory.transactions.map((one) => (
        <Card key={one.id} transaction={one} isFocused={focus.transactions?.includes(one.id) ?? false} />
      ))}
      <StartedAs memory={memory} />
    </>
  );
}
