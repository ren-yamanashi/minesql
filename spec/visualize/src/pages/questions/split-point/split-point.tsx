import type { Answer } from "../answer";
import { Nodes } from "../nodes/nodes";
import { SplitFigure } from "./split-figure";

const records = [10, 20, 30, 40];

export const splitPoint: Answer = {
  ask: "新しいレコードは、最後に挿入したレコードの隣に入るか",
  cases: [
    {
      id: "after",
      when: "すぐ後ろに入る",
      then: "新しいレコードの位置で分ける",
      figure: <SplitFigure full={{ records, last: 40, key: 50 }} />,
      effect: "左は詰まったまま残り、続きは右に入る",
      details: [
        { rule: "split-direction", part: "cases.1" },
        {
          rule: "split-right-position",
          part: "cases.1",
          figure: <SplitFigure full={{ records, last: 20, key: 25 }} />,
        },
        {
          rule: "split-right-position",
          part: "otherwise",
          figure: <SplitFigure full={{ records, last: 30, key: 35 }} />,
        },
        {
          rule: "early-split",
          figure: (
            <Nodes
              isStacked
              nodes={[
                { cells: "レコード:15 _", label: "順方向の挿入が続いたリーフノード" },
                {
                  cells: "レコード:15 _",
                  label: "再編成すれば入る量がページサイズの 1/16 の近くまで減ってから、次のノードへ移る",
                },
                { cells: "レコード:6 _:10", label: "今、挿入しているリーフノード" },
              ]}
            />
          ),
        },
      ],
      simulation: "90 を末尾に挿入して分割",
    },
    {
      id: "before",
      when: "すぐ前に入る",
      then: "新しいレコードの位置で分ける",
      figure: <SplitFigure full={{ records, last: 10, key: 5 }} />,
      effect: "右は詰まったまま残り、続きは左に入る",
      details: [
        { rule: "split-direction", part: "cases.2" },
        { rule: "split-left-position", part: "cases.1", figure: <SplitFigure full={{ records, last: 30, key: 25 }} /> },
        {
          rule: "split-left-position",
          part: "otherwise",
          figure: <SplitFigure full={{ records, last: 20, key: 15 }} />,
        },
      ],
    },
    {
      id: "apart",
      when: "隣ではない",
      then: "真ん中で分ける",
      figure: <SplitFigure full={{ records, last: 40, key: 25 }} />,
      effect: "どちらのノードにも空きが残る",
      details: [
        { rule: "split-direction", part: "otherwise" },
        { rule: "split-middle" },
        { rule: "split-single-record" },
      ],
      simulation: "65 をノードの途中に挿入して分割",
    },
  ],
  common: [
    "insert-direction",
    "last-insert-set",
    "insert-after-split",
    "new-node-page",
    "split-retry",
    "split-always-fits",
  ],
};
