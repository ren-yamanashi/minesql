import type { Answer } from "../answer";
import { Arrow, Nodes } from "../nodes/nodes";

export const mergeWhere: Answer = {
  ask: "減ったノードのレコードは、どちらの兄弟ノードに入るか。左を先に確かめる",
  cases: [
    {
      id: "left",
      when: "左に入る",
      then: "左の兄弟ノードの末尾に移す",
      figure: (
        <>
          <Nodes nodes={[{ cells: "10 20 _" }, { cells: "+40 _ _", label: "減ったノード" }, { cells: "50 60 70" }]} />
          <Arrow label="マージすると" />
          <Nodes nodes={[{ cells: "10 20 +40" }, { cells: "50 60 70" }]} />
        </>
      ),
      effect: "減ったノードは無くなる",
      details: [{ rule: "merge-left" }],
      simulation: "パージで左の兄弟ノードへマージ",
    },
    {
      id: "right",
      when: "左に入らず、右に入る",
      then: "右の兄弟ノードの先頭に移す",
      figure: (
        <>
          <Nodes nodes={[{ cells: "10 20 30" }, { cells: "+40 _ _", label: "減ったノード" }, { cells: "50 60 _" }]} />
          <Arrow label="マージすると" />
          <Nodes nodes={[{ cells: "10 20 30" }, { cells: "+40 50 60" }]} />
        </>
      ),
      effect: "減ったノードは無くなる",
      details: [{ rule: "merge-right" }],
    },
    {
      id: "neither",
      when: "どちらにも入らない",
      then: "マージしない",
      figure: (
        <Nodes nodes={[{ cells: "10 20 30" }, { cells: "+40 _ _", label: "減ったノード" }, { cells: "50 60 70" }]} />
      ),
      effect: "3 つのノードがそのまま残る",
      details: [{ rule: "merge-needs-fit" }, { rule: "no-redistribute" }],
    },
  ],
  common: ["can-merge", "merge-reorganize-sibling", "merge-relink"],
};
