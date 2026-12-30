import { Box, Flow, Label, Picture, Stroke } from "../buffer-questions/shapes";
import type { Answer } from "../questions/answer";

const SNAPSHOT = ["START TRANSACTION", "WITH CONSISTENT", "SNAPSHOT"];
const LINE = 96;
const AT = { start: 74, commit: 196, select: 279 };

type Props = { start: string[]; viewAt: "start" | "select"; label: string };

/** The start of a transaction, a commit of another one and the first SELECT over time, with when the Read View is made. */
function Timeline({ start, viewAt, label }: Props) {
  return (
    <Picture width={340} height={190} label={label}>
      <Box x={1} y={10} width={146} height={60} lines={start} />
      <Box x={AT.commit - 44} y={10} width={88} height={60} lines={["ほかの", "コミット", "値 10 → 11"]} kind="dirty" />
      <Box x={AT.select - 35} y={10} width={70} height={60} lines={["最初の", "SELECT"]} />
      {Object.values(AT).map((x) => (
        <Stroke key={x} d={`M${x} 70 V${LINE}`} />
      ))}
      <Flow d={`M4 ${LINE} H334`} />
      <Label x={AT.commit} y={LINE + 18} text="時間の向き" isMuted />
      <Flow d={`M${AT[viewAt]} ${LINE} V123`} />
      <Box x={AT[viewAt] - 59} y={126} width={118} height={28} lines={["Read View を作る"]} kind="memory" isMarked />
      <Label x={4} y={182} text={`SELECT は値 ${viewAt === "start" ? 10 : 11} を読む`} anchor="start" isStrong />
    </Picture>
  );
}

export const snapshotStart: Answer = {
  lead: (
    <p>
      違うのは、Read View を作る時点。図では、開始から最初の SELECT までの間に、ほかのトランザクションが値を 10 から 11
      に変えてコミットする
    </p>
  ),
  ask: "どちらで始めるか。WITH CONSISTENT SNAPSHOT なら、分離レベルは何か",
  cases: [
    {
      id: "begin",
      when: "BEGIN (REPEATABLE READ)",
      then: "最初の SELECT で Read View を作る",
      figure: <Timeline start={["BEGIN"]} viewAt="select" label="BEGIN では、最初の SELECT で Read View を作る" />,
      effect: "最初の SELECT より前のコミットは見える",
      details: [{ rule: "view-creation", part: "rows.REPEATABLE READ" }],
      simulation: "最初の Consistent Read で Read View を作る",
    },
    {
      id: "repeatable-read",
      when: "SNAPSHOT (REPEATABLE READ)",
      then: "開始と同時に Read View を作る",
      figure: <Timeline start={SNAPSHOT} viewAt="start" label="REPEATABLE READ では、開始と同時に Read View を作る" />,
      effect: "開始の後のコミットは見えない",
      details: [{ rule: "consistent-snapshot" }],
    },
    {
      id: "read-committed",
      when: "SNAPSHOT (READ COMMITTED)",
      then: "開始のときは Read View を作らない",
      figure: (
        <Timeline start={SNAPSHOT} viewAt="select" label="READ COMMITTED では、開始のときに Read View を作らない" />
      ),
      effect: "READ COMMITTED では、SELECT ごとに作る",
      details: [{ rule: "consistent-snapshot" }, { rule: "view-creation", part: "rows.READ COMMITTED" }],
    },
  ],
  common: [],
};
