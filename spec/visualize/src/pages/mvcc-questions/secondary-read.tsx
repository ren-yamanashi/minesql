import type { ReactNode } from "react";
import { Box, Flow, Label, Picture } from "../buffer-questions/shapes";
import type { Answer } from "../questions/answer";

type Props = {
  newestOnPage: number;
  /** The other records of the page, when one comparison settles them too. */
  others?: string[];
  reason: string;
  result: string;
  label: string;
  children: ReactNode;
};

const CLUSTERED = { x: 176, width: 162, height: 42 };

/** The page of a secondary index with the record that is read, and `children` as what is done in the clustered index. */
function Read({ newestOnPage, others = [], reason, result, label, children }: Props) {
  return (
    <Picture width={340} height={266} label={label}>
      <Box x={10} y={4} width={320} height={32} lines={["Read View: 必ず見える上限 101、見えない下限 101"]} />
      <Label x={10} y={62} text="セカンダリインデックス" anchor="start" />
      <Box x={10} y={70} width={146} height={others.length === 0 ? 96 : 142} />
      <Label x={83} y={92} text={`ページの最大の ID ${newestOnPage}`} />
      <Box x={20} y={104} width={126} height={42} lines={["値 200", "主キー 10"]} kind="memory" isMarked />
      {others.map((line, at) => (
        <Box key={line} x={20} y={152 + at * 28} width={126} height={24} lines={[line]} kind="memory" isMarked />
      ))}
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
      newestOnPage={89}
      others={["値 300、主キー 20", "値 400、主キー 30"]}
      reason="89 は、必ず見える上限 101 より小さい"
      result="1 回比べるだけで、3 件とも見える"
      label="ページの最大の ID が必ず見える上限より小さいので、クラスタ化インデックスを引き直さない"
    >
      <Box {...CLUSTERED} y={104} lines={["引き直さない"]} kind="off" />
    </Read>
  );
}

function LookedUp() {
  return (
    <Read
      newestOnPage={103}
      reason="103 では決まらないが、今のバージョンの ID 90 は見える"
      result="今のバージョンを返す"
      label="主キーでクラスタ化インデックスを引き直し、今のバージョンの ID を Read View に当てる"
    >
      <Flow d="M146 125 H173" />
      <Box {...CLUSTERED} y={104} lines={["今のバージョン (ID 90)", "主キー 10、値 200"]} kind="memory" />
    </Read>
  );
}

function Compared() {
  return (
    <Read
      newestOnPage={103}
      reason="1 つ前のバージョンの値 100 は、レコードの値 200 と違う"
      result="このレコードからは行を返さない"
      label="引き直した後に 1 つ前のバージョンまで戻り、そのバージョンをセカンダリインデックスのレコードと比べる"
    >
      <Flow d="M146 125 H164 V91 H173" />
      <Box {...CLUSTERED} y={70} lines={["今のバージョン (ID 103)", "主キー 10、値 200"]} kind="off" />
      <Flow d="M256 112 V149" text="見えない" x={265} y={134} anchor="start" />
      <Box {...CLUSTERED} y={152} lines={["1 つ前のバージョン (ID 90)", "主キー 10、値 100"]} kind="memory" />
      <Flow d="M176 182 H83 V149" text="比べる" x={130} y={200} />
    </Read>
  );
}

export const secondaryRead: Answer = {
  lead: (
    <p>
      セカンダリインデックスのレコードは、トランザクション ID を持たない。代わりに、ページが持つ最大のトランザクション
      ID を、Read View
      の必ず見える上限と比べる。ロールバックポインタも持たないので、古いバージョンはクラスタ化インデックスからたどる。図の
      ID はトランザクション ID
    </p>
  ),
  ask: "ページの最大の ID だけで、見えると決まるか。決まらないなら、どのバージョンが見えるか",
  cases: [
    {
      id: "seen",
      when: "ページの最大の ID で決まる",
      then: "引き直さずに、見えると決める",
      figure: <Seen />,
      effect: "同じページのほかのレコードも、すべて見えると決まる。多くのレコードは、ここで決まる",
      details: [{ rule: "secondary-visibility" }, { rule: "secondary-delete-marked" }],
    },
    {
      id: "looked-up",
      when: "決まらず、今のバージョンが見える",
      then: "主キーで引き直し、今のバージョンを返す",
      figure: <LookedUp />,
      effect: "ID 103 が変えたのは、同じページのほかのレコード",
      details: [{ rule: "secondary-lookup-clustered" }],
    },
    {
      id: "compared",
      when: "決まらず、1 つ前のバージョンまで戻る",
      then: "選んだバージョンを、レコードと比べる",
      figure: <Compared />,
      effect: "等しければ、選んだバージョンを返す",
      details: [{ rule: "compare-with-secondary" }, { rule: "compare-fields" }, { rule: "secondary-mismatch" }],
    },
  ],
  common: ["secondary-no-transaction-id"],
};
