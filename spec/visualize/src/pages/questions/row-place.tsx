import type { Answer } from "./answer";
import { Arrow, Nodes } from "./nodes/nodes";

export const rowPlace: Answer = {
  ask: "どのインデックスで探したか",
  cases: [
    {
      id: "clustered",
      when: "クラスタ化インデックス (主キーで探す)",
      then: "着いたレコードが行",
      figure: (
        <Nodes
          isStacked
          nodes={[
            { cells: "最小 30", label: "クラスタ化インデックスのルートノード" },
            { cells: "10 +20", label: "リーフノード: 主キー 20 の行の全カラム" },
          ]}
        />
      ),
      effect: "クラスタ化インデックスがテーブル本体なので、主キーで探すと行に直接届く",
      details: [{ rule: "clustered-is-table" }, { rule: "clustered-key-is-primary-key" }],
    },
    {
      id: "secondary",
      when: "セカンダリインデックス",
      then: "クラスタ化インデックスを主キーで引き直して行を得る",
      figure: (
        <>
          <Nodes
            isStacked
            nodes={[
              { cells: "最小:1.5 m:1.5", label: "セカンダリインデックスのルートノード" },
              { cells: "a,10:1.5 +k,20:1.5", label: "リーフノード: キー k と主キー 20" },
            ]}
          />
          <Arrow label="主キー 20 で引き直すと" />
          <Nodes
            isStacked
            nodes={[
              { cells: "最小 30", label: "クラスタ化インデックスのルートノード" },
              { cells: "10 +20", label: "リーフノード: 主キー 20 の行の全カラム" },
            ]}
          />
        </>
      ),
      effect: "セカンダリインデックスのレコードは、主キーを持つ",
      details: [{ rule: "secondary-has-primary-key" }, { rule: "clustered-is-table" }],
    },
  ],
  common: [],
};
