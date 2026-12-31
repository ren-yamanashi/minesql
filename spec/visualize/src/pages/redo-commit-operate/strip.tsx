import { BLOCK, HEADER } from "../redo-overview/figures/lsn";
import { endOf, type Log, type Mtr } from "./log";
import { firstShown, ROW, SHOWN, spansOf, STRIP, STRIPS, WIDTH, xOf } from "./place";
import type { Part } from "./simulate/trace";

const CHECKSUM = 4;
/** The width from which a piece has room for the kind of its mini-transaction, and for the shortest of the kinds. */
const WIDE = 42;
const WIDE_FOR_UNDO = 30;
const KINDS = { undo: "undo", change: "変更", commit: "コミット" };

function Records({ mtr, y, first }: { mtr: Mtr; y: number; first: number }) {
  const spans = spansOf(mtr).filter(({ from }) => from >= first * BLOCK);
  const widest = spans.toSorted((a, b) => b.to - b.from - (a.to - a.from))[0];
  const wide = mtr.kind === "undo" ? WIDE_FOR_UNDO : WIDE;
  return (
    <g className={`redo-records is-by-${mtr.by}${mtr.isCopied ? "" : " is-gap"}`}>
      {spans.map((span) => {
        const x = xOf(first, span.from);
        const width = xOf(first, span.to) - x;
        return (
          <g key={span.from}>
            <rect x={x} y={y + 1} width={width} height={STRIP.height - 2} />
            {span === widest && (
              <text x={x + width / 2} y={y + (width < wide ? 27 : 20)}>
                T{mtr.by}
              </text>
            )}
            {span === widest && width >= wide && (
              <text x={x + width / 2} y={y + 35}>
                {mtr.isCopied ? KINDS[mtr.kind] : "コピー前"}
              </text>
            )}
          </g>
        );
      })}
    </g>
  );
}

type Props = {
  part: Exclude<Part, "flush-list">;
  name: string;
  place: string;
  log: Log;
  /** The LSN up to which the redo log has come here. */
  upTo: number;
  mark: string;
  isFocused: boolean;
  isLost: boolean;
};

/** The redo log as far as it has come to one place, on the scale of the LSN that every strip shares. */
export function Strip({ part, name, place, log, upTo, mark, isFocused, isLost }: Props) {
  const y = STRIPS[part];
  const first = firstShown(log);
  const x = Math.max(xOf(first, upTo), ROW.x);
  const isRight = x > ROW.x + ROW.width / 2;
  const come = log.mtrs.filter((mtr) => part === "log-buffer" || endOf(mtr) <= upTo);
  return (
    <g className={`redo-strip${isFocused ? " is-focused" : ""}${isLost ? " is-lost" : ""}`}>
      <rect className="redo-band" x="0" y={y - 26} width={WIDTH} height={STRIP.height + 34} rx="6" />
      <text className="redo-name" x="8" y={y + 20}>
        {name}
      </text>
      <text className="redo-note" x="8" y={y + 37}>
        {isLost ? "失われた" : place}
      </text>
      {Array.from({ length: SHOWN }, (_, at) => first + at).map((block) => {
        const left = xOf(first, block * BLOCK);
        const right = xOf(first, (block + 1) * BLOCK);
        const header = xOf(first, block * BLOCK + HEADER) - left;
        const checksum = right - xOf(first, (block + 1) * BLOCK - CHECKSUM);
        return (
          <g key={block} className="redo-block">
            <rect x={left} y={y} width={right - left} height={STRIP.height} />
            <rect className="is-edge" x={left} y={y} width={header} height={STRIP.height} />
            <rect className="is-edge" x={right - checksum} y={y} width={checksum} height={STRIP.height} />
          </g>
        );
      })}
      {come.map((mtr) => (
        <Records key={mtr.data.from} mtr={mtr} y={y} first={first} />
      ))}
      <path className="redo-mark" d={`M${x} ${y - 10} V${y + STRIP.height}`} />
      <text className={`redo-mark-text${isRight ? " is-right" : ""}`} x={x + (isRight ? -5 : 5)} y={y - 8}>
        {mark} {upTo}
      </text>
    </g>
  );
}
