import type { ReactNode } from "react";
import { CELL, CHIP, pageX, placeFlush, ROW, ROWS, WIDTH } from "./place";
import { blockOf, type Pool } from "./pool";
import { PAGES } from "./scale";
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
const FILE_WIDTH = (ROW.width - FILE.gap) / 2;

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

/** The files on disk: the redo log, the doublewrite file and the pages of the data file. */
export function Files({ pool, focus, Name }: RowProps) {
  const { copy } = pool;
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
        text={copy === undefined ? "写しは無い" : `ページ ${copy.page} の写し (LSN ${copy.lsn} まで)`}
        isFocused={focus.parts?.includes("doublewrite") ?? false}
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
