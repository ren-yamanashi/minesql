import type { ReactNode } from "react";
import { Box, Flow, Label, Picture } from "../buffer-questions/shapes";
import type { Answer } from "../questions/answer";

type Props = { newestOnPage: number; reason: string; result: string; label: string; children: ReactNode };

const CLUSTERED = { x: 196, y: 104, width: 134, height: 42 };

/** The page of a secondary index with the record to lock, and `children` as what is done in the clustered index. */
function Check({ newestOnPage, reason, result, label, children }: Props) {
  return (
    <Picture width={340} height={222} label={label}>
      <Box x={10} y={4} width={320} height={32} lines={["進行中のトランザクション: ID 10 と ID 12"]} />
      <Label x={10} y={62} text="セカンダリインデックス" anchor="start" />
      <Box x={10} y={70} width={146} height={90} />
      <Label x={83} y={92} text={`ページの最大の ID ${newestOnPage}`} />
      <Box x={20} y={104} width={126} height={42} lines={["値 20", "主キー 1"]} kind="memory" isMarked />
      <Label x={CLUSTERED.x} y={62} text="クラスタ化インデックス" anchor="start" />
      {children}
      <Label x={10} y={190} text={reason} anchor="start" />
      <Label x={10} y={212} text={result} anchor="start" isStrong />
    </Picture>
  );
}

function LookUp({ id }: { id: number }) {
  return (
    <>
      <Flow d="M146 125 H193" />
      <Box {...CLUSTERED} lines={["主キー 1", `ID ${id}`]} kind="memory" />
    </>
  );
}

export const implicitSecondary: Answer = {
  lead: (
    <p>
      挿入や変更をしたトランザクションは、行ロックを作らなくても、そのレコードに X
      のレコードロックを持つと扱われる。これが暗黙のロック。セカンダリインデックスのレコードはトランザクション ID
      を持たないので、ページが持つ最大のトランザクション ID から調べる。図の ID はトランザクション ID
    </p>
  ),
  ask: "ページの最大の ID は、進行中の最小の ID より小さいか。小さくないなら、クラスタ化インデックスから引いた ID は進行中で、そのトランザクションがこのセカンダリインデックスのレコードを変えたか",
  cases: [
    {
      id: "none",
      when: "ページの最大の ID の方が小さい",
      then: "暗黙のロックは無い",
      figure: (
        <Check
          newestOnPage={8}
          reason="8 は、進行中の最小の ID 10 より小さい"
          result="暗黙のロックは無い"
          label="ページの最大の ID が進行中の最小の ID より小さいので、クラスタ化インデックスを引かない"
        >
          <Box {...CLUSTERED} lines={["引かない"]} kind="off" />
        </Check>
      ),
      effect: "同じページのほかのレコードにも、暗黙のロックは無い",
      details: [{ rule: "implicit-secondary", part: "cases.1" }],
    },
    {
      id: "active",
      when: "引いた ID が進行中で、これを変えた",
      then: "そのトランザクションが持つ",
      figure: (
        <Check
          newestOnPage={12}
          reason="このレコードを挿入した ID 12 は進行中"
          result="ID 12 が X のレコードロックを持つと扱う"
          label="進行中の ID 12 がこのレコードを挿入したので、ID 12 が暗黙のロックを持つ"
        >
          <LookUp id={12} />
        </Check>
      ),
      effect: "行ロックを要求するほかのトランザクションは、暗黙のロックを通常の行ロックに変えてから待つ",
      details: [{ rule: "implicit-secondary-look-up", part: "cases.2" }, { rule: "convert-implicit" }],
    },
    {
      id: "unchanged",
      when: "進行中だが、これを変えていない",
      then: "暗黙のロックは無い",
      figure: (
        <Check
          newestOnPage={12}
          reason="この行で ID 12 が変えたのは、ほかのカラムだけ"
          result="暗黙のロックは無い"
          label="進行中の ID 12 は値 20 のレコードを変えていないので、暗黙のロックは無い"
        >
          <LookUp id={12} />
        </Check>
      ),
      effect:
        "ページの 12 は、ID 12 が同じページのほかのレコードを変えたため。値 20 のレコードを変えたかは、クラスタ化インデックスのレコードの古いバージョンを undo ログから作って調べる",
      details: [{ rule: "implicit-secondary-look-up", part: "otherwise" }],
    },
    {
      id: "ended",
      when: "引いた ID が進行中でない",
      then: "暗黙のロックは無い",
      figure: (
        <Check
          newestOnPage={12}
          reason="このレコードを挿入した ID 8 は終わっている"
          result="暗黙のロックは無い"
          label="クラスタ化インデックスのレコードの ID 8 が終わっているので、暗黙のロックは無い"
        >
          <LookUp id={8} />
        </Check>
      ),
      effect: "ID 12 が変えたのは、同じページのほかのレコード",
      details: [
        { rule: "implicit-secondary", part: "otherwise" },
        { rule: "implicit-secondary-look-up", part: "cases.1" },
      ],
    },
  ],
  common: ["modified-implicit", "convert-implicit-not-secondary"],
};
