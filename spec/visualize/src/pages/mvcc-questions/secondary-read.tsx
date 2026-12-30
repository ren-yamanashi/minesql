import type { ReactNode } from "react";
import { Box, Flow, Label, Picture } from "../buffer-questions/shapes";
import type { Answer } from "../questions/answer";

type Props = { newestOnPage: number; reason: string; result: string; label: string; children: ReactNode };

const CLUSTERED = { x: 196, width: 134, height: 42 };

/** The page of a secondary index with the record that is read, and `children` as what is done in the clustered index. */
function Read({ newestOnPage, reason, result, label, children }: Props) {
  return (
    <Picture width={340} height={266} label={label}>
      <Box x={10} y={4} width={320} height={32} lines={["Read View: 必ず見える上限 10、見えない下限 10"]} />
      <Label x={10} y={62} text="セカンダリインデックス" anchor="start" />
      <Box x={10} y={70} width={146} height={96} />
      <Label x={83} y={92} text={`ページの最大の ID ${newestOnPage}`} />
      <Box x={20} y={104} width={126} height={42} lines={["値 20", "主キー 1"]} kind="memory" isMarked />
      <Label x={CLUSTERED.x} y={62} text="クラスタ化インデックス" anchor="start" />
      {children}
      <Label x={10} y={234} text={reason} anchor="start" />
      <Label x={10} y={256} text={result} anchor="start" isStrong />
    </Picture>
  );
}

function Seen() {
  return (
    <Read
      newestOnPage={8}
      reason="8 は、必ず見える上限 10 より小さい"
      result="このレコードは見える"
      label="ページの最大の ID が必ず見える上限より小さいので、クラスタ化インデックスを引き直さない"
    >
      <Box {...CLUSTERED} y={104} lines={["引き直さない"]} kind="off" />
    </Read>
  );
}

function LookedUp() {
  return (
    <Read
      newestOnPage={12}
      reason="12 では決まらないが、今の版の ID 9 は見える"
      result="今の版を返す"
      label="主キーでクラスタ化インデックスを引き直し、今の版の ID を Read View に当てる"
    >
      <Flow d="M146 125 H193" />
      <Box {...CLUSTERED} y={104} lines={["今の版 (ID 9)", "主キー 1、値 20"]} kind="memory" />
    </Read>
  );
}

function Compared() {
  return (
    <Read
      newestOnPage={12}
      reason="1 つ前の版の値 10 は、レコードの値 20 と違う"
      result="このレコードからは行を返さない"
      label="引き直した後に 1 つ前の版まで戻り、その版をセカンダリインデックスのレコードと比べる"
    >
      <Flow d="M146 125 H176 V91 H193" />
      <Box {...CLUSTERED} y={70} lines={["今の版 (ID 12)", "主キー 1、値 20"]} kind="off" />
      <Flow d="M263 112 V149" text="見えない" x={272} y={134} anchor="start" />
      <Box {...CLUSTERED} y={152} lines={["1 つ前の版 (ID 9)", "主キー 1、値 10"]} kind="memory" />
      <Flow d="M196 182 H83 V149" text="比べる" x={140} y={200} />
    </Read>
  );
}

export const secondaryRead: Answer = {
  lead: (
    <p>
      セカンダリインデックスのレコードは、トランザクション ID を持たない。代わりに、ページが持つ最大のトランザクション
      ID を、Read View の必ず見える上限と比べる。図の ID はトランザクション ID
    </p>
  ),
  ask: "ページの最大の ID だけで、見えると決まるか。決まらないなら、どの版が見えるか",
  cases: [
    {
      id: "seen",
      when: "ページの最大の ID で決まる",
      then: "引き直さずに、見えると決める",
      figure: <Seen />,
      effect: "同じページのほかのレコードも、すべて見えると決まる",
      details: [{ rule: "secondary-visibility" }, { rule: "secondary-delete-marked" }],
    },
    {
      id: "looked-up",
      when: "決まらず、今の版が見える",
      then: "主キーで引き直し、今の版を返す",
      figure: <LookedUp />,
      effect: "ID 12 が変えたのは、同じページのほかのレコード",
      details: [{ rule: "secondary-lookup-clustered" }],
    },
    {
      id: "compared",
      when: "決まらず、1 つ前の版まで戻る",
      then: "選んだ版を、レコードと比べる",
      figure: <Compared />,
      effect: "等しければ、選んだ版を返す",
      details: [{ rule: "compare-with-secondary" }, { rule: "compare-fields" }, { rule: "secondary-mismatch" }],
    },
  ],
  common: ["secondary-no-transaction-id"],
};
