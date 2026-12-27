import type { Answer } from "../answer";
import { Lifeline } from "./lifeline";

export const oldVersion: Answer = {
  ask: "レコードを書いたバージョンに、そのカラムはあったか",
  cases: [
    {
      id: "dropped",
      when: "もう消されていた",
      then: "何も読まない",
      figure: <Lifeline life={{ added: 0, dropped: 1 }} version={1} />,
      effect: "レコードに値が無いので、長さも読まない",
      details: [{ rule: "read-old-version", part: "cases.1" }],
    },
    {
      id: "not-added",
      when: "まだ足されていなかった",
      then: "定義の既定値を使う",
      figure: <Lifeline life={{ added: 2 }} version={1} />,
      effect: "レコードに値が無い",
      details: [{ rule: "read-old-version", part: "cases.2" }, { rule: "added-version" }],
    },
    {
      id: "there",
      when: "あった",
      then: "レコードから読む",
      figure: <Lifeline life={{ added: 0 }} version={1} />,
      effect: "後で消されたカラムなら、読んだ値を捨てる",
      details: [
        { rule: "read-dropped-column", figure: <Lifeline life={{ added: 0, dropped: 2 }} version={1} /> },
        { rule: "read-old-version", part: "otherwise" },
      ],
    },
  ],
  common: [
    "row-version-write",
    "row-version-read",
    "added-column-position",
    "definition-position",
    "version-info",
    "row-version-max",
    "row-version-over",
  ],
};
