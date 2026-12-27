import type { Answer } from "./answer";
import { Arrow, Incoming, Nodes } from "./nodes/nodes";

export const noRoom: Answer = {
  ask: "そのままでは入らないレコードに、場所を作れるか。左から順に確かめる",
  cases: [
    {
      id: "reorganize",
      when: "詰め直せば入る",
      then: "ノードを詰め直して書く",
      figure: (
        <>
          <Incoming text="25" size={2} />
          <Nodes nodes={[{ cells: "10 _ 30 _ 50" }]} />
          <Arrow label="詰め直すと" />
          <Nodes nodes={[{ cells: "10 +25:2 30 50" }]} />
        </>
      ),
      effect: "ノードの数は変わらない",
      details: [{ rule: "reorganize" }, { rule: "insert-switch-to-pessimistic" }],
      simulation: "2 マスの 25 を、ノードを詰め直して挿入",
    },
    {
      id: "right-sibling",
      when: "末尾への挿入で、右に入る",
      then: "右の兄弟ノードの先頭に書く",
      figure: (
        <>
          <Incoming text="45" />
          <Nodes nodes={[{ cells: "10 20 30 40" }, { cells: "60 70 _ _" }]} />
          <Arrow label="右の兄弟ノードに書くと" />
          <Nodes nodes={[{ cells: "10 20 30 40" }, { cells: "+45 60 70 _" }]} />
        </>
      ),
      effect: "分割を避けられる",
      details: [{ rule: "insert-to-right-sibling" }, { rule: "insert-to-right-sibling-done" }],
      simulation: "85 を右の兄弟ノードに挿入して分割を避ける",
    },
    {
      id: "split",
      when: "どちらでも入らない",
      then: "ノードを分割して書く",
      figure: (
        <>
          <Incoming text="25" />
          <Nodes nodes={[{ cells: "10 20 30 40" }]} />
          <Arrow label="分割すると" />
          <Nodes nodes={[{ cells: "10 20 +25 _" }, { cells: "30 40 _ _" }]} />
        </>
      ),
      effect: "ノードが 1 つ増え、親ノードにも挿入する",
      details: [{ rule: "split-propagate" }, { rule: "split-reach-root" }, { rule: "raise-height" }],
      simulation: "65 をノードの途中に挿入して分割",
      next: "split-point",
    },
  ],
  common: [
    "insert-space",
    "early-split",
    "fits-as-is",
    "fits-after-reorganize",
    "empty-free-space",
    "data-size",
    "directory-reserve",
  ],
};
