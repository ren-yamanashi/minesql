import type { RuleRef, TreeExample, TreeStep } from "./example";
import {
  BOUNDARY,
  COUNT_ONLY,
  LEAF_MARKS_ONLY,
  LEAF_PASSES,
  leafRecords,
  MOVED_LAST_INSERT,
  PAGES,
  TO_PESSIMISTIC,
} from "./example-parts";
import type { Tree } from "./tree";

const wideTree = (keys: number[], last: number): Tree => ({
  root: "root",
  capacity: 9,
  nodes: [
    {
      id: "root",
      page: 4,
      level: 1,
      records: [
        { key: "min", child: "left" },
        { key: 10, child: "leaf" },
      ],
    },
    { id: "left", page: 10, level: 0, records: leafRecords(1, 3, 5), next: "leaf" },
    { id: "leaf", page: 20, level: 0, records: leafRecords(...keys), lastInsert: { key: last } },
  ],
});

const FULL = [10, 20, 30, 40, 50, 60, 70, 80, 90];

/** The end of a split of the leaf, which is the same wherever the leaf is cut. */
const finishSplit = (boundary: number, inserted: number, writeRules?: RuleRef[]): TreeStep[] => [
  {
    flow: "insert",
    level: 0,
    step: "link",
    ops: [{ op: "link", nodes: ["leaf", "new"] }],
  },
  {
    flow: "insert",
    level: 0,
    step: "parent-key",
    ops: [{ op: "add-record", node: "root", record: { key: boundary, child: "new" } }],
  },
  {
    flow: "insert",
    level: 0,
    step: "write-after-split",
    ops: [
      { op: "add-record", node: "new", record: { key: inserted } },
      { op: "set-last-insert", node: "new", lastInsert: { key: inserted } },
    ],
    rules: writeRules,
  },
];

export const withoutSplit: TreeExample = {
  id: "fits",
  title: "分割なし",
  summary: "空きのあるリーフノードに 50 を入れる",
  premises: ["1 ノードに 9 件まで入る", "最後の挿入は 20", COUNT_ONLY],
  initial: wideTree([10, 20, 30, 40, 60], 20),
  steps: [
    {
      flow: "insert",
      level: 0,
      passes: ["leaf-latch"],
      step: "fits",
      ops: [],
      position: { node: "leaf", after: 40, label: "50 の位置" },
      rules: [{ rule: "insert-position" }],
    },
    {
      flow: "insert",
      level: 0,
      step: "write",
      ops: [{ op: "add-record", node: "leaf", record: { key: 50 } }],
    },
    {
      flow: "insert",
      level: 0,
      step: "update-directory",
      ops: [{ op: "set-last-insert", node: "leaf", lastInsert: { key: 50, direction: "方向なし" } }],
      rules: [{ rule: "last-insert-set" }, { rule: "insert-direction", part: "otherwise" }],
      note: "ページディレクトリの変化は、この図には描かない",
    },
  ],
};

export const middleSplit: TreeExample = {
  id: "split-middle",
  title: "リーフの分割 (途中に入れる)",
  summary: "満杯のリーフノードに、最後の挿入と離れた 55 を入れる",
  premises: [
    "1 ノードに 9 件まで入る",
    "最後の挿入は 90",
    MOVED_LAST_INSERT,
    BOUNDARY,
    COUNT_ONLY,
    PAGES,
    LEAF_MARKS_ONLY,
  ],
  initial: wideTree(FULL, 90),
  steps: [
    {
      flow: "insert",
      level: 0,
      passes: LEAF_PASSES,
      step: "fits-after-reorganize",
      ops: [],
      position: { node: "leaf", after: 50, label: "55 の位置" },
      rules: [{ rule: "insert-position" }],
    },
    {
      flow: "insert",
      level: 0,
      passes: TO_PESSIMISTIC,
      step: "split-position",
      ops: [],
      position: { node: "leaf", after: 50, label: "55 の位置" },
      cut: { node: "leaf", before: 50 },
      rules: [{ rule: "split-direction", part: "otherwise" }],
      note: "(9 + 2) / 2 = 5 (切り捨て) なので、5 番目の 50 から後ろを移す",
    },
    {
      flow: "insert",
      level: 0,
      step: "split",
      ops: [
        { op: "add-node", node: "new", page: 21, beside: "leaf", side: "right" },
        { op: "move-records", from: "leaf", to: "new", keys: [50, 60, 70, 80, 90] },
      ],
      rules: [{ rule: "new-node-page", part: "rows.右" }],
    },
    ...finishSplit(50, 55, [{ rule: "insert-after-split", part: "otherwise" }]),
  ],
};

export const rightSplit: TreeExample = {
  id: "split-right",
  title: "リーフの分割 (末尾に続けて入れる)",
  summary: "満杯のリーフノードに、最後の挿入 90 の直後になる 100 を入れる",
  premises: ["1 ノードに 9 件まで入る", "最後の挿入は 90", BOUNDARY, COUNT_ONLY, PAGES, LEAF_MARKS_ONLY],
  initial: wideTree(FULL, 90),
  steps: [
    {
      flow: "insert",
      level: 0,
      passes: LEAF_PASSES,
      step: "fits-after-reorganize",
      ops: [],
      position: { node: "leaf", after: 90, label: "100 の位置" },
      rules: [{ rule: "insert-position" }],
    },
    {
      flow: "insert",
      level: 0,
      passes: TO_PESSIMISTIC,
      step: "split-position",
      ops: [],
      position: { node: "leaf", after: 90, label: "100 の位置" },
      cut: { node: "leaf", before: "end" },
      rules: [
        { rule: "split-direction", part: "cases.1" },
        { rule: "split-right-position", part: "otherwise" },
      ],
    },
    {
      flow: "insert",
      level: 0,
      step: "split",
      ops: [{ op: "add-node", node: "new", page: 21, beside: "leaf", side: "right" }],
      rules: [{ rule: "new-node-page", part: "rows.右" }],
      note: "挿入位置の後ろにレコードが無いので、移すレコードは無い",
    },
    ...finishSplit(100, 100, [{ rule: "insert-after-split", part: "otherwise" }]),
  ],
};
