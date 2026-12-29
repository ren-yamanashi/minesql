import { AGGRESSIVE, FILES, MARGIN, SYNC } from "./bounds";
import { BAR, BARS, CARD, HEIGHT, isPast, ROW, WIDTH, xOf } from "./place";
import type { Part } from "./simulate/trace";
import { candidateOf, dirtyPages, fileName, fileOf, freeLimit, isWaiting, type Space } from "./space";
import "./space-view.css";

function Card({
  at,
  name,
  state,
  isFocused,
  isUrgent,
}: Record<"name" | "state", string> & Record<"isFocused" | "isUrgent", boolean> & { at: number }) {
  const x = ROW.x + at * (CARD.width + CARD.gap);
  return (
    <g className={`space-card${isFocused ? " is-focused" : ""}${isUrgent ? " is-urgent" : ""}`}>
      <rect x={x} y={CARD.y} width={CARD.width} height={CARD.height} rx="6" />
      <text className="space-card-name" x={x + 12} y={CARD.y + 23}>
        {name}
      </text>
      <text x={x + 12} y={CARD.y + 43}>
        {state}
      </text>
    </g>
  );
}

/** Two lines at LSNs in ascending order, with their names above the bar or below it. */
function Marks({
  space,
  y,
  isAbove,
  marks,
}: {
  space: Space;
  y: number;
  isAbove: boolean;
  marks: readonly [string, number][];
}) {
  const places = marks.map(([, lsn]) => xOf(space, lsn));
  return marks.map(([name, lsn], at) => {
    const x = places[at] ?? 0;
    const isBefore = x > ROW.x + ROW.width * 0.6;
    // A name goes away from its line over the line of the other mark, which is shorter so as not to cross it
    const isFar = marks.length > 1 && (at === 0) !== (places[0] ?? 0) > ROW.x + ROW.width * 0.6;
    const line = isFar ? 2 : 1;
    const end = isAbove ? y - line * 17 + 6 : y + BAR.height + line * 17 - 4;
    return (
      <g key={name} className={`space-mark ${isAbove ? "is-main" : "is-bound"}`}>
        <path d={isAbove ? `M${x} ${end - 8} V${y + BAR.height}` : `M${x} ${y} V${end}`} />
        <text className={isBefore ? "is-right" : undefined} x={x + (isBefore ? -5 : 5)} y={end}>
          {name} {lsn}
          {isPast(space, lsn) ? " (右の端より先)" : ""}
        </text>
      </g>
    );
  });
}

function Name({ y, name, note }: Record<"name" | "note", string> & { y: number }) {
  return (
    <>
      <text className="space-name" x="8" y={y + 13}>
        {name}
      </text>
      <text className="space-note" x="8" y={y + 29}>
        {note}
      </text>
    </>
  );
}

function Files({ space }: { space: Space }) {
  const { oldest, current, spares } = space.files;
  const width = ROW.width / FILES;
  const needed = fileOf(space.checkpoint.lsn);
  const y = BARS.files;
  return (
    <>
      {Array.from({ length: current - oldest + 1 + spares }, (_, at) => oldest + at).map((file) => (
        <rect
          key={file}
          className={`space-file ${file > current ? "is-spare" : file < needed ? "is-old" : "is-needed"}`}
          x={ROW.x + (file - oldest) * width + 1}
          y={y}
          width={width - 2}
          height={BAR.height}
          rx="2"
        />
      ))}
      <text x={ROW.x} y={y + 47}>
        {fileName(oldest)}
      </text>
      <text className="is-middle" x={Math.min(Math.max(xOf(space, space.lsn), ROW.x + 85), WIDTH - 90)} y={y - 7}>
        書いているファイル {fileName(current)}
      </text>
      {spares > 0 && (
        <text className="is-right" x={ROW.x + ROW.width} y={y + 47}>
          {fileName(current + spares, true)}
        </text>
      )}
    </>
  );
}

/** The free space of the redo log files, the dirty pages that keep the checkpoint back, and the files, on one scale of the LSN. */
export function SpaceView({ space, focus = [] }: { space: Space; focus?: readonly Part[] }) {
  const { lsn, tail, checkpoint, cleaner, checkpointer, clock, files } = space;
  const [limit, waits, dirty] = [freeLimit(space), isWaiting(space), dirtyPages(space)];
  const [atCheckpoint, atTail, atLsn, atLimit] = [checkpoint.lsn, tail, lsn, limit].map((one) => xOf(space, one));
  const band = (y: number, height: number, isOn: boolean) => (
    <rect className={`space-band${isOn ? " is-focused" : ""}`} x="0" y={y} width={WIDTH} height={height} rx="6" />
  );
  return (
    <div className="space">
      <svg viewBox={`0 0 ${WIDTH} ${HEIGHT}`} role="img" aria-label="redo ログファイルの空きの状態">
        <Name y={CARD.y + 12} name="スレッド" note={`時計 ${clock} 秒`} />
        <Card
          at={0}
          name="新しい変更を始めるスレッド"
          state={waits ? "チェックポイントが進むまで待っている" : "待たずに変更を始められる"}
          isFocused={focus.includes("changes")}
          isUrgent={waits}
        />
        <Card
          at={1}
          name="ページクリーナー"
          state={
            cleaner.isSyncing
              ? "同期フラッシュを行っている"
              : cleaner.isWoken
                ? "起こされた。すぐに次の周を始める"
                : "1 秒ごとに 1 周する"
          }
          isFocused={focus.includes("cleaner")}
          isUrgent={cleaner.isSyncing || cleaner.isWoken}
        />
        <Card
          at={2}
          name="チェックポイントのスレッド"
          state={
            checkpointer.isWoken
              ? "起こされた。すぐに次の周を始める"
              : `前回のチェックポイントは ${checkpoint.at} 秒の時点`
          }
          isFocused={focus.includes("checkpointer")}
          isUrgent={checkpointer.isWoken}
        />

        {band(74, 126, focus.includes("lsn"))}
        <Name y={BARS.redo} name="redo ログの空き" note="右ほど新しい" />
        <rect
          className="space-free"
          x={atCheckpoint}
          y={BARS.redo}
          width={atLimit - atCheckpoint}
          height={BAR.height}
        />
        <rect className="space-used" x={atCheckpoint} y={BARS.redo} width={atLsn - atCheckpoint} height={BAR.height} />
        <Marks
          space={space}
          y={BARS.redo}
          isAbove
          marks={[
            ["チェックポイントの LSN", checkpoint.lsn],
            ["今の LSN", lsn],
          ]}
        />
        <Marks
          space={space}
          y={BARS.redo}
          isAbove={false}
          marks={[
            [
              "チェックポイントの LSN の候補が進んでいて、今の LSN がここに届くと、すぐに書く",
              checkpoint.lsn + AGGRESSIVE - MARGIN,
            ],
            ["空きの限界", limit],
          ]}
        />

        {band(204, 108, focus.includes("lsn"))}
        <Name y={BARS.flush} name="フラッシュリスト" note={`${dirty} ページ`} />
        <rect className="space-dirty" x={atTail} y={BARS.flush} width={atLsn - atTail} height={BAR.height} />
        <Marks
          space={space}
          y={BARS.flush}
          isAbove
          marks={[
            ["チェックポイントの LSN の候補", candidateOf(space)],
            [dirty === 0 ? "末尾が無いので、今の LSN" : "末尾の LSN", tail],
          ]}
        />
        <Marks
          space={space}
          y={BARS.flush}
          isAbove={false}
          marks={[["今の LSN がここを超えると、同期フラッシュを行う", candidateOf(space) + SYNC - MARGIN]]}
        />

        {band(BARS.files - 22, 88, focus.includes("files"))}
        <Name y={BARS.files} name="redo ログファイル" note={`予備 ${files.spares} 本`} />
        <Files space={space} />
      </svg>
    </div>
  );
}
