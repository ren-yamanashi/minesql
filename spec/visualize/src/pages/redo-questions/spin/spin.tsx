import { models, REDO } from "../../../model/model";
import { Box, Flow, Picture } from "../../buffer-questions/shapes";
import type { Answer } from "../../questions/answer";
import { places } from "../places";
import { Graph } from "./graph";
import { limitOf, marksOf, settings } from "./limit";

// The type inferred from the JSON is that of another module's elements
const elements = models[REDO].elements as unknown as Record<string, { name: string }>;
const { low, half, high } = marksOf();
const top = limitOf(low);
const EXAMPLE = 10;

function slowFrom(): string {
  const quantity = places.rules
    .ruleOf("sync-time-average")
    ?.quantities?.find(({ subject }) => subject === "同期にかかる平均の時間");
  if (quantity === undefined) throw new Error("no quantity: sync-time-average");
  return `${quantity.value} ${quantity.unit}`;
}

function reasonOf(part: string): string {
  const reason = places.rules.ruleOf("spin-limit")?.reasons?.find((one) => one.part === part);
  if (reason?.when === undefined) throw new Error(`no reason: ${part}`);
  return `${reason.when}は、${reason.text}`;
}

/** Who measures the two values that the limit of the spins is decided from. */
function Measured() {
  return (
    <Picture width={640} height={104} label="スピンの上限回数を決める 2 つの値は、ほかのスレッドが測って置いておく">
      <Box x={10} y={8} width={150} height={36} lines={[elements.masterThread.name]} kind="thread" />
      <Flow d="M160 26 H216" text="測る" x={188} y={20} />
      <Box x={220} y={8} width={200} height={36} lines={["CPU の使用率"]} kind="memory" />
      <Box x={10} y={60} width={150} height={36} lines={[elements["redo.threads.flusher"].name]} kind="thread" />
      <Flow d="M160 78 H216" text="測る" x={188} y={72} />
      <Box x={220} y={60} width={200} height={36} lines={["同期にかかる平均の時間"]} kind="memory" />
      <Flow d="M480 40 H452 V26 H424" text="読む" x={452} y={56} />
      <Flow d="M480 64 H452 V78 H424" />
      <Box x={480} y={34} width={150} height={36} lines={["コミットするスレッド"]} kind="thread" isMarked />
    </Picture>
  );
}

// A decision table has no parts to name, so every case shows the whole table
const TABLE = [{ rule: "spin-limit" }];

export const spin: Answer = {
  lead: (
    <>
      <p>
        コミットするスレッドは、スピンの上限回数を CPU の使用率と、同期にかかる平均の時間から決める。2
        つの値は自分では測らず、ほかのスレッドが測って置いた値を読む。グラフは、使える CPU のコアが {settings.cores}{" "}
        で、設定が既定のときの上限回数
      </p>
      <Measured />
    </>
  ),
  ask: "CPU の使用率 (全コア) と、同期にかかる時間は、どれだけか",
  cases: [
    {
      id: "idle",
      when: `${low}% より小さい`,
      then: "スピンせずに、すぐに眠る",
      figure: <Graph label={`使用率が ${low}% より小さいと、上限回数は 0`} range={[0, low]} />,
      effect: reasonOf("rows.1"),
      details: TABLE,
    },
    {
      id: "room",
      when: `${low}% 以上、${half}% より小さい`,
      then: "使用率が低いほど、長くスピンする",
      figure: (
        <Graph
          label={`使用率が ${low}% から ${half}% までは、使用率が上がるほど上限回数が減る`}
          range={[low, half]}
          example={EXAMPLE}
        />
      ),
      effect: `上限回数は、${top} 回から ${settings.spins} 回まで減っていく`,
      details: TABLE,
    },
    {
      id: "half",
      when: `${half}% 以上、${high}% より小さい`,
      then: `${settings.spins} 回までスピンする`,
      figure: (
        <Graph label={`使用率が ${half}% から ${high}% までは、上限回数は ${settings.spins}`} range={[half, high]} />
      ),
      effect: "上限回数は、スピンの回数の設定のまま",
      details: TABLE,
    },
    {
      id: "busy",
      when: `${high}% 以上`,
      then: "スピンせずに、すぐに眠る",
      figure: <Graph label={`使用率が ${high}% 以上だと、上限回数は 0`} range={[high, 100]} />,
      effect: reasonOf("rows.2"),
      details: TABLE,
    },
    {
      id: "slow-sync",
      when: "同期が遅い",
      then: "CPU の使用率によらず、スピンしない",
      figure: <Graph label="同期にかかる平均の時間が長いと、どの使用率でも上限回数は 0" range={[0, 100]} isSlow />,
      effect: `同期にかかる平均の時間が ${slowFrom()}以上なら、上限回数を 0 にする`,
      details: [{ rule: "sync-time-average" }],
    },
  ],
  common: ["cpu-usage-interval", "cpu-usage"],
};
