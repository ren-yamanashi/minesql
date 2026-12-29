import type { Answer } from "../questions/answer";
import { Box, Flow, Picture } from "./shapes";

const ASKER = "読み書きを出すスレッド";
const RECEIVER = "専用のスレッド";

/** The OS does the reads and writes, and the threads of the storage engine only receive that they are done. */
function ByOs() {
  return (
    <Picture width={500} height={150} label="Linux では、OS が読み書きを進め、専用のスレッドが完了を受け取る">
      <Box x={10} y={24} width={150} height={40} lines={[ASKER]} kind="thread" />
      <Flow d="M160 44 H197" text="要求" x={179} y={16} />
      <Box x={200} y={24} width={130} height={40} lines={["OS の非同期 I/O"]} />
      <Flow d="M330 44 H367" text="読み書き" x={349} y={16} />
      <Box x={370} y={24} width={120} height={40} lines={["ディスク"]} kind="disk" />
      <Flow d="M265 64 V101" text="完了" x={275} y={88} anchor="start" />
      <Box x={200} y={104} width={130} height={40} lines={[RECEIVER]} kind="thread" isMarked />
    </Picture>
  );
}

/** The threads of the storage engine do the reads and writes themselves, apart from the thread that asked. */
function ByThreads() {
  return (
    <Picture width={500} height={96} label="ほかの OS では、専用のスレッドが読み書きをして、完了も受け取る">
      <Box x={10} y={24} width={150} height={40} lines={[ASKER]} kind="thread" />
      <Flow d="M160 44 H197" text="要求" x={179} y={16} />
      <Box x={200} y={24} width={130} height={40} lines={[RECEIVER]} kind="thread" isMarked />
      <Flow d="M330 36 H367" text="読み書き" x={349} y={16} />
      <Box x={370} y={24} width={120} height={40} lines={["ディスク"]} kind="disk" />
      <Flow d="M370 54 H333" text="完了" x={349} y={82} />
    </Picture>
  );
}

export const ioCompletion: Answer = {
  ask: "OS は何か",
  cases: [
    {
      id: "linux",
      when: "Linux",
      then: "OS の非同期 I/O を使う",
      figure: <ByOs />,
      effect: "専用のスレッドは、完了を受け取る",
      details: [{ rule: "async-io-by-os", part: "rows.Linux" }],
    },
    {
      id: "other",
      when: "ほかの OS",
      then: "ストレージエンジンが、自分のスレッドで非同期に見せる",
      figure: <ByThreads />,
      effect: "専用のスレッドが、読み書きもする",
      details: [{ rule: "async-io-by-os", part: "rows.ほかの OS" }],
    },
  ],
  common: ["async-io", "io-threads"],
};
