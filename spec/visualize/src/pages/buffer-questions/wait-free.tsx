import type { Answer } from "../questions/answer";
import { quantityOf } from "./model-values";
import { Box, Bracket, Flow, Label, Picture } from "./shapes";

function WakeCleaner() {
  return (
    <Picture width={500} height={84} label="空きブロックを待つスレッドが、ページクリーナーを起こす">
      <Box x={10} y={22} width={180} height={40} lines={["空きブロックを待つスレッド"]} kind="thread" />
      <Flow d="M190 42 H337" text="起こす" x={265} y={34} />
      <Box x={340} y={22} width={150} height={40} lines={["ページクリーナー"]} kind="thread" />
    </Picture>
  );
}

const ROUND = { width: 70, height: 28, first: 110 };

/** A round of the page cleaner and the next one, which starts after the whole wait or as soon as a thread asks. */
function Rounds({ y, next, isAsked = false }: { y: number; next: number; isAsked?: boolean }) {
  const end = ROUND.first + ROUND.width;
  return (
    <>
      <Box x={ROUND.first} y={y} width={ROUND.width} height={ROUND.height} lines={["1 周"]} kind="thread" />
      <Bracket from={end + 2} to={next - 2} y={y + ROUND.height / 2} />
      <Box x={next} y={y} width={ROUND.width} height={ROUND.height} lines={["1 周"]} kind="thread" isMarked={isAsked} />
    </>
  );
}

function EarlyRound() {
  const { value, unit } = quantityOf("cleaner-interval", "ページクリーナーの周期");
  return (
    <Picture width={500} height={150} label="要求があると、ページクリーナーは待ちを切り上げて次の 1 周を始める">
      <Label x={10} y={32} text="要求が無い" anchor="start" />
      <Rounds y={14} next={340} />
      <Label x={260} y={22} text={`${value} ${unit}待つ`} />
      <Label x={10} y={108} text="要求がある" anchor="start" />
      <Flow d="M275 54 V87" text="空きブロックを取るスレッドの要求" x={285} y={72} anchor="start" />
      <Rounds y={90} next={240} isAsked />
      <Flow d="M110 136 H470" text="時間" x={486} y={140} />
    </Picture>
  );
}

export const waitFree: Answer = {
  ask: "空きブロックが無いとき、だれが何をするか",
  cases: [
    {
      id: "waiter",
      when: "空きブロックを待つスレッド",
      then: "ページクリーナーも起こす",
      figure: <WakeCleaner />,
      effect: "ページクリーナーは、LRU リストの末尾から空きブロックを作る",
      details: [{ rule: "wake-cleaner" }],
    },
    {
      id: "cleaner",
      when: "ページクリーナー",
      then: "待たずに、次の 1 周を始める",
      figure: <EarlyRound />,
      effect: "要求が無ければ、決まった間隔で 1 周する",
      details: [{ rule: "cleaner-wake" }],
    },
  ],
  common: [],
};
