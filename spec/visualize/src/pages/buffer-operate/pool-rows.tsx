import type { ReactNode } from "react";
import { BLOCK, CELL, CHIP, pageX, placeFlush, readyPlace, ROW, ROWS, type Span, sublistsOf, WIDTH } from "./place";
import { blockOf, type Dump, DUMP_FILE, type Pool, SPACE } from "./pool";
import { OLD_MIN_LENGTH, PAGES } from "./scale";
import type { Focus } from "./simulate/trace";

export type NameProps = { name: string; x: number; y: number; isCentered?: boolean };
export type NameView = (props: NameProps) => ReactNode;

const pages = Array.from({ length: PAGES }, (_, at) => at + 1);

type CellProps = { page: number; y: number; text: string; classes: (string | false)[] };

function PageCell({ page, y, text, classes }: CellProps) {
  const middle = pageX(page) + CELL.width / 2;
  return (
    <g className={["pool-cell", ...classes].filter(Boolean).join(" ")}>
      <rect x={pageX(page) + 1} y={y} width={CELL.width - 2} height={CELL.height} rx="3" />
      <text className="pool-cell-page" x={middle} y={y + 15}>
        ページ {page}
      </text>
      <text className="pool-cell-value" x={middle} y={y + 31}>
        {text}
      </text>
    </g>
  );
}

type RowProps = { pool: Pool; focus: Focus; Name: NameView };

export function PageTable({ pool, focus, Name }: RowProps) {
  return (
    <g>
      <Name name="ページテーブル" x={0} y={ROWS.table + 17} />
      <text className="pool-note" x="0" y={ROWS.table + 33}>
        ページ ID → ブロック
      </text>
      {pages.map((page) => {
        const id = pool.table[page];
        return (
          <PageCell
            key={page}
            page={page}
            y={ROWS.table}
            text={id === undefined ? "–" : `ブロック ${id}`}
            classes={[id === undefined && "is-empty", focus.wanted === page && "is-wanted"]}
          />
        );
      })}
    </g>
  );
}

function Sublist({ name, span, Name }: { name: string; span: Span; Name: NameView }) {
  return (
    <g className="pool-sublist">
      <path d={`M${span.from + 5} ${ROWS.lru - 6} v-6 H${span.to - 5} v6`} />
      <Name name={name} x={(span.from + span.to) / 2} y={ROWS.lru - 18} isCentered />
    </g>
  );
}

type ListProps = { pool: Pool; Name: NameView };

/** The names around the row of the LRU list, whose blocks are drawn with those of the other rows. */
export function LruList({ pool, Name }: ListProps) {
  const sublists = sublistsOf(pool);
  return (
    <g>
      <Name name="LRU リスト" x={0} y={ROWS.lru + 17} />
      <text className="pool-note" x="0" y={ROWS.lru + 33}>
        左が先頭、右が末尾
      </text>
      {sublists === undefined ? (
        <text className="pool-note" x={ROW.x + 6} y={ROWS.lru - 14}>
          ブロックが {OLD_MIN_LENGTH} 個になるまで、境目 (midpoint) は無い
        </text>
      ) : (
        <>
          <Sublist name="New Sublist" span={sublists.new} Name={Name} />
          <Sublist name="Old Sublist" span={sublists.old} Name={Name} />
          <line
            className="pool-midpoint"
            x1={sublists.old.from}
            x2={sublists.old.from}
            y1={ROWS.lru - 8}
            y2={ROWS.lru + BLOCK.height + 8}
          />
          <Name name="midpoint" x={sublists.old.from} y={ROWS.lru + BLOCK.height + 21} isCentered />
        </>
      )}
    </g>
  );
}

/** The names around the row of the free list, and the place of the block read into. */
export function FreeList({ pool, Name }: ListProps) {
  return (
    <g>
      <Name name="フリーリスト" x={0} y={ROWS.free + 17} />
      <text className="pool-note" x="0" y={ROWS.free + 33}>
        左が先頭
      </text>
      {pool.free.length === 0 && (
        <text className="pool-note" x={ROW.x + 6} y={ROWS.free + 42}>
          空きブロックは無い
        </text>
      )}
      {pool.ready !== undefined && (
        <rect
          className="pool-ready"
          x={readyPlace.x - 4}
          y={readyPlace.y - 4}
          width={BLOCK.width + 8}
          height={BLOCK.height + 8}
          rx="8"
        />
      )}
    </g>
  );
}

export function FlushList({ pool, focus, Name }: RowProps) {
  const places = placeFlush(pool);
  return (
    <g>
      <Name name="フラッシュリスト" x={0} y={ROWS.flush + 17} />
      <text className="pool-note" x="0" y={ROWS.flush + 33}>
        左が先頭 (新しい)
      </text>
      {pool.flush.length === 0 && (
        <text className="pool-note" x={ROW.x + 6} y={ROWS.flush + 24}>
          ダーティーページは無い
        </text>
      )}
      {pool.flush.map((id) => {
        const { x, y } = places.get(id) ?? { x: 0, y: 0 };
        return (
          <g
            key={id}
            className={`pool-chip${focus.blocks?.includes(id) ? " is-focused" : ""}`}
            style={{ transform: `translate(${x}px, ${y}px)` }}
          >
            <rect width={CHIP.width} height={CHIP.height} rx="4" />
            <text className="pool-chip-block" x={CHIP.width / 2} y="16">
              ブロック {id}
            </text>
            <text className="pool-chip-lsn" x={CHIP.width / 2} y="32">
              LSN {blockOf(pool, id).oldestLsn}
            </text>
          </g>
        );
      })}
    </g>
  );
}

const FILE = { height: 46, gap: 16 };
const FILE_WIDTH = (ROW.width - 2 * FILE.gap) / 3;

function dumpText(dump: Dump | undefined): string {
  if (dump === undefined) return "まだ無い";
  const lines = dump.pages.map((page) => `${SPACE},${page}`).join(" ");
  return `${DUMP_FILE}${dump.isIncomplete ? ".incomplete" : ""}: ${lines === "" ? "1 行も無い" : lines}`;
}

type FileProps = { name: string; x: number; text: string; isFocused: boolean; Name: NameView };

function FileBox({ name, x, text, isFocused, Name }: FileProps) {
  return (
    <g className={`pool-file${isFocused ? " is-focused" : ""}`}>
      <rect x={x} y={ROWS.files} width={FILE_WIDTH} height={FILE.height} rx="4" />
      <Name name={name} x={x + 10} y={ROWS.files + 18} />
      <text className="pool-file-text" x={x + 10} y={ROWS.files + 36}>
        {text}
      </text>
    </g>
  );
}

/** The files on disk: the redo log, the doublewrite file, the dump file and the pages of the data file. */
export function Files({ pool, focus, Name }: RowProps) {
  const { copies } = pool;
  return (
    <g>
      <rect
        className="pool-disk"
        x="0"
        y={ROWS.files - 22}
        width={WIDTH}
        height={ROWS.data + CELL.height + 26 - ROWS.files}
      />
      <text className="pool-note" x="6" y={ROWS.files - 6}>
        ここから下はディスク
      </text>
      <FileBox
        name="redo ログ"
        x={ROW.x}
        text={`記録した LSN ${pool.lsn}、ディスクに書いた LSN ${pool.redoSynced}`}
        isFocused={focus.parts?.includes("redo") ?? false}
        Name={Name}
      />
      <FileBox
        name="二重書き込みファイル"
        x={ROW.x + FILE_WIDTH + FILE.gap}
        text={
          copies === undefined ? "写しは無い" : `最後に書いた写し: ページ ${copies.map(({ page }) => page).join("、")}`
        }
        isFocused={focus.parts?.includes("doublewrite") ?? false}
        Name={Name}
      />
      <FileBox
        name="ダンプのファイル"
        x={ROW.x + 2 * (FILE_WIDTH + FILE.gap)}
        text={dumpText(pool.dump)}
        isFocused={focus.parts?.includes("dump") ?? false}
        Name={Name}
      />
      <Name name="データファイル" x={6} y={ROWS.data + 17} />
      <text className="pool-note" x="6" y={ROWS.data + 33}>
        書かれた変更の LSN
      </text>
      {pages.map((page) => (
        <PageCell
          key={page}
          page={page}
          y={ROWS.data}
          text={pool.disk[page] === undefined ? "–" : `LSN ${pool.disk[page]}`}
          classes={[
            pool.disk[page] === undefined && "is-empty",
            focus.wanted === page && "is-wanted",
            (focus.pages?.includes(page) ?? false) && "is-focused",
          ]}
        />
      ))}
    </g>
  );
}
