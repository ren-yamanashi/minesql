import { Box, type Kind, Label, Picture, Stroke } from "./shapes";

/** What a thread does, from the row of the time it starts. A wait takes the rows until what it waits for. */
export type Act = { at: number; rows?: number; lines: string[]; kind?: Kind; isMarked?: boolean };

export type Thread = { name: string; acts: Act[] };

const LANE = { left: 6, width: 200, gap: 12, top: 30, row: 46, box: 38 };
const FOOT = 20;

/** Two threads side by side with the time going down, so that what one does while the other waits is on its rows. */
export function Threads({ label, threads }: { label: string; threads: [Thread, Thread] }) {
  const rows = Math.max(...threads.flatMap(({ acts }) => acts.map(({ at, rows: span = 1 }) => at + span)));
  const width = LANE.left * 2 + LANE.width * 2 + LANE.gap;
  const bottom = LANE.top + rows * LANE.row;
  return (
    <Picture width={width} height={bottom + FOOT} label={label}>
      {threads.map(({ name, acts }, lane) => {
        const x = LANE.left + lane * (LANE.width + LANE.gap);
        return (
          <g key={name} className="buffer-qa-thread">
            <Label x={x + LANE.width / 2} y={16} text={name} isStrong />
            <Stroke d={`M${x + LANE.width / 2} 24 V${bottom}`} />
            {acts.map(({ at, rows: span = 1, lines, kind, isMarked }) => (
              <Box
                key={at}
                x={x}
                y={LANE.top + at * LANE.row}
                width={LANE.width}
                height={LANE.box + (span - 1) * LANE.row}
                lines={lines}
                kind={kind}
                isMarked={isMarked}
              />
            ))}
          </g>
        );
      })}
      <Label x={width / 2} y={bottom + 14} text="上から下へ、時間の順" isMuted />
    </Picture>
  );
}
