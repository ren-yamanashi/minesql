import { blockOf, type Pool } from "../buffer-operate/pool";

/** A dirty block at the LSN of its first change, on the line of the redo log. */
export type Mark = { id: number; lsn: number; x: number };

/** The flush list against the redo log at one time: its blocks by their LSNs, and where the checkpoint stands. */
export type Stage = { title: string; left: number; marks: Mark[]; checkpoint: number };

export const STAGE = { width: 480, gap: 60, left: 30 };

/** The room at each end of the line of the redo log, for the block that stands at the end. */
const EDGE = 110;
/** How far before the LSN of the tail the checkpoint is drawn, since the redo log takes a width off that LSN. */
const BEFORE = 36;

/** The flush list before and after the block at its tail is written, each against the redo log. */
export function stagesOf(pool: Pool): Stage[] {
  const tail = pool.flush.at(-1);
  if (tail === undefined) return [];
  const lsnOf = (id: number): number => blockOf(pool, id).oldestLsn ?? 0;
  const lsns = pool.flush.map(lsnOf);
  const first = Math.min(...lsns);
  const span = Math.max(...lsns) - first || 1;
  const stage = (title: string, left: number, ids: readonly number[]): Stage => {
    const marks = ids.map((id) => ({
      id,
      lsn: lsnOf(id),
      x: left + EDGE + ((lsnOf(id) - first) / span) * (STAGE.width - 2 * EDGE),
    }));
    return { title, left, marks, checkpoint: (marks.at(-1)?.x ?? left + EDGE) - BEFORE };
  };
  const rest = pool.flush.slice(0, -1);
  const before = stage(`末尾のブロック ${tail} を書き出す前`, STAGE.left, pool.flush);
  if (rest.length === 0) return [before];
  return [before, stage(`末尾のブロック ${tail} を書き出した後`, STAGE.left + STAGE.width + STAGE.gap, rest)];
}
