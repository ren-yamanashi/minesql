import { RedoStrip } from "./log-strip";
import { MemoryView } from "./memory-view";
import { PageCell } from "./page-cells";
import { COLUMN, columnOf, COPY_HEIGHT, DISK, HEIGHT, LEFT, MEMORY, ROW_TOPS, stripOf, WIDTH } from "./place";
import { type Disk, PAGES, type Server, syncedLsn } from "./server";
import type { Focus, Part } from "./simulate/trace";
import "./server-view.css";

function Copies({ copies, isFocused }: { copies: Disk["copies"]; isFocused: boolean }) {
  const y = ROW_TOPS.copies;
  return (
    <g>
      {isFocused && (
        <rect
          className="recovery-focus"
          x={LEFT - 6}
          y={y - 3}
          width={WIDTH - LEFT + 2}
          height={COPY_HEIGHT + 6}
          rx="6"
        />
      )}
      <text className="recovery-name" x="10" y={y + 13}>
        ダブルライト
      </text>
      <text className="recovery-name" x="10" y={y + 28}>
        ファイル
      </text>
      {copies.length === 0 && (
        <text className="recovery-note" x={LEFT + 4} y={y + 20}>
          コピーは無い
        </text>
      )}
      {copies.map(({ page, content }) => (
        <g key={page} className="recovery-copy">
          <rect x={columnOf(page)} y={y} width={COLUMN.width} height={COPY_HEIGHT} rx="3" />
          <text className="is-middle" x={columnOf(page) + COLUMN.width / 2} y={y + 20}>
            コピー (Page LSN {content.lsn})
          </text>
        </g>
      ))}
    </g>
  );
}

/** The disk over the memory of the server, with each page in one column. */
export function ServerView({ server, focus = {} }: { server: Server; focus?: Focus }) {
  const { disk, memory } = server;
  const strip = stripOf(server);
  const isOn = (part: Part) => focus.parts?.includes(part) ?? false;
  return (
    <div className="recovery-server">
      <svg viewBox={`0 0 ${WIDTH} ${HEIGHT}`} role="img" aria-label="ディスクとメモリの状態">
        <defs>
          <pattern id="recovery-torn" width="8" height="8" patternUnits="userSpaceOnUse" patternTransform="rotate(45)">
            <line x1="0" x2="0" y1="0" y2="8" />
          </pattern>
        </defs>
        <rect className="recovery-zone is-disk" x="1" y={DISK.y} width={WIDTH - 2} height={DISK.height} rx="8" />
        <rect
          className={`recovery-zone is-memory${memory === undefined ? " is-stopped" : ""}`}
          x="1"
          y={MEMORY.y}
          width={WIDTH - 2}
          height={MEMORY.height}
          rx="8"
        />
        <text className="recovery-name" x="10" y={ROW_TOPS.files + 16}>
          データファイル
        </text>
        <g className={`recovery-flush-lsn${isOn("flush-lsn") ? " is-focused" : ""}`}>
          <rect x="6" y={ROW_TOPS.files + 38} width={LEFT - 18} height="42" rx="5" />
          <text className="recovery-note" x="14" y={ROW_TOPS.files + 55}>
            フラッシュ LSN
          </text>
          <text className="recovery-value" x="14" y={ROW_TOPS.files + 73}>
            {disk.flushLsn}
          </text>
        </g>
        {PAGES.map((id) => (
          <PageCell
            key={id}
            id={id}
            y={ROW_TOPS.files}
            page={disk.pages[id]}
            isTorn={disk.pages[id].isTorn}
            isFocused={focus.files?.includes(id) ?? false}
          />
        ))}
        <Copies copies={disk.copies} isFocused={isOn("copies")} />
        <text className="recovery-name" x="10" y={ROW_TOPS.redo + 18}>
          redo ログ
        </text>
        <text className="recovery-name" x="10" y={ROW_TOPS.redo + 34}>
          ファイル
        </text>
        <RedoStrip
          strip={strip}
          checkpoint={disk.checkpoint}
          synced={syncedLsn(disk)}
          focused={{ redo: isOn("redo"), checkpoint: isOn("checkpoint") }}
        />
        <text className="recovery-zone-name is-right" x={WIDTH - 10} y={DISK.y + DISK.height - 9}>
          ディスク (止まっても残る)
        </text>
        <text className="recovery-zone-name is-right" x={WIDTH - 10} y={MEMORY.y + MEMORY.height - 9}>
          メモリ (止まると消える)
        </text>
        <MemoryView memory={memory} strip={strip} focus={focus} />
      </svg>
    </div>
  );
}
