import { Arrowhead, ARROW } from "./arrowhead";
import { type Stage, STAGE, stagesOf } from "./checkpoint-figure";
import { pool } from "./levels";
import "./checkpoint-level.css";
import "./pool-level.css";

const SIZE = { width: 1080, height: 290 };
const CHIP = { width: 70, height: 44, y: 92 };
const BAND = { y: 160, height: 24 };

const stages = stagesOf(pool);

function StageView({ title, left, marks, checkpoint }: Stage) {
  const right = left + STAGE.width;
  return (
    <g>
      <text className="buffer-check-text is-title" x={left} y={72}>
        {title}
      </text>
      <rect className="buffer-check-band" x={left} y={BAND.y} width={checkpoint - left} height={BAND.height} />
      <rect
        className="buffer-check-band is-kept"
        x={checkpoint}
        y={BAND.y}
        width={right - checkpoint}
        height={BAND.height}
      />
      {marks.map(({ id, lsn, x }) => (
        <g key={id} className="buffer-pool-piece is-dirty is-chip">
          <rect x={x - CHIP.width / 2} {...CHIP} rx="5" />
          <text className="is-small" x={x} y={CHIP.y + 18}>{`ブロック ${id}`}</text>
          <text className="is-main" x={x} y={CHIP.y + 36}>{`LSN ${lsn}`}</text>
          <path className="buffer-check-tick" d={`M${x} ${CHIP.y + CHIP.height} V${BAND.y + BAND.height}`} />
        </g>
      ))}
      <path className="buffer-check-mark" d={`M${checkpoint} ${BAND.y - 8} V${BAND.y + BAND.height + 8}`} />
      <text className="buffer-check-text is-middle is-mark" x={checkpoint} y={BAND.y + BAND.height + 24}>
        チェックポイントの LSN
      </text>
      <text className="buffer-check-text is-end" x={checkpoint - 8} y={BAND.y + BAND.height + 46}>
        ← 再利用できる
      </text>
      <text className="buffer-check-text" x={checkpoint + 8} y={BAND.y + BAND.height + 46}>
        クラッシュリカバリで読む →
      </text>
    </g>
  );
}

/** Below the row of the flush list: why the list is in the order of the LSNs, as the redo log before and after the tail is written. */
export function CheckpointLevel() {
  if (stages.length === 0) return null;
  const [, after] = stages;
  return (
    <svg
      className="buffer-check"
      viewBox={`0 0 ${SIZE.width} ${SIZE.height}`}
      style={{ left: 20, top: 230, width: SIZE.width }}
      aria-label="フラッシュリストの末尾と、チェックポイントの LSN"
    >
      <Arrowhead />
      <text className="buffer-check-text is-lead" x={0} y={16}>
        フラッシュリストを最初の変更の LSN のおおよその順に持つのは、末尾のブロックの LSN から、チェックポイントの LSN
        を決めるため
      </text>
      <text className="buffer-check-text is-lead" x={0} y={36}>
        ページクリーナーが末尾から書き出すほど、チェックポイントが進んで redo ログを再利用できる
      </text>
      {stages.map((stage) => (
        <StageView key={stage.title} {...stage} />
      ))}
      {after !== undefined && (
        <g className="buffer-flow">
          <path d={`M${after.left - STAGE.gap + 12} ${BAND.y + 12} H${after.left - 12}`} markerEnd={ARROW} />
        </g>
      )}
      <text className="buffer-check-text is-note" x={0} y={SIZE.height - 28}>
        帯は redo ログで、左が古い変更、右が新しい変更
      </text>
      <text className="buffer-check-text is-note" x={0} y={SIZE.height - 8}>
        チェックポイントの LSN の決め方 (前後を許す幅を引くこと、ダーティーページがないときの値) は、redo ログが定める
      </text>
    </svg>
  );
}
