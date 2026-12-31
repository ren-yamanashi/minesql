import type { Answer } from "./answer";
import { Arrow, Nodes } from "./nodes/nodes";
import { SlotRange } from "./slot-range";

export const slotCount: Answer = {
  lead: <SlotRange />,
  ask: "挿入や削除の後、スロットが所有するレコードは何個か",
  cases: [
    {
      id: "over",
      when: "8 個を超えた",
      then: "スロットを 2 つに分ける",
      figure: (
        <>
          <Nodes nodes={[{ cells: "10 20 30 40 +45 50 60 70 80", label: "9 個" }]} />
          <Arrow label="分けると" />
          <Nodes
            nodes={[
              { cells: "10 20 30 40", label: "4 個" },
              { cells: "+45 50 60 70 80", label: "5 個" },
            ]}
          />
        </>
      ),
      effect: "4 番目のレコードが、新しいスロットの所有者になる",
      details: [{ rule: "slot-split" }, { rule: "owned-count-on-insert" }],
      simulation: "45 を挿入してスロットを分割",
    },
    {
      id: "move",
      when: "4 個を下回り、上隣が 5 個以上",
      then: "上隣から 1 つ移す",
      figure: (
        <>
          <Nodes
            nodes={[
              { cells: "10 20 30", label: "3 個" },
              { cells: "+40 50 60 70 80", label: "上隣 5 個" },
            ]}
          />
          <Arrow label="移すと" />
          <Nodes
            nodes={[
              { cells: "10 20 30 +40", label: "4 個" },
              { cells: "50 60 70 80", label: "4 個" },
            ]}
          />
        </>
      ),
      effect: "スロットの数は変わらない",
      details: [{ rule: "slot-balance" }],
      simulation: "10 を削除して、上隣のスロットから 1 つ移す",
    },
    {
      id: "join",
      when: "4 個を下回り、上隣が 4 個以下",
      then: "上隣とまとめる",
      figure: (
        <>
          <Nodes
            nodes={[
              { cells: "+10 +20 +30", label: "3 個" },
              { cells: "40 50 60 70", label: "上隣 4 個" },
            ]}
          />
          <Arrow label="まとめると" />
          <Nodes nodes={[{ cells: "+10 +20 +30 40 50 60 70", label: "7 個" }]} />
        </>
      ),
      effect: "スロットが 1 つ減る",
      details: [{ rule: "slot-balance" }],
      simulation: "20 を削除して、上隣のスロットとまとめる",
    },
  ],
  common: ["slot-owned-count"],
};
