import type { Detail } from "./box-size";

export type ViewName = "around" | "inside" | "node";

export type ViewDefinition = {
  name: ViewName;
  /** The element the view is about. */
  scope: string;
  /**
   * neighbours: the scope and the other modules that relate to it.
   * parts: the direct children of the scope and the relations between them.
   * contents: everything in the scope, with its attributes as boxes.
   */
  shows: "neighbours" | "parts" | "contents";
  /** What the boxes hold, and which way the lines run, until the reader chooses. */
  detail: Detail;
  direction: "LR" | "TB";
  tab: string;
  title: string;
  question: string;
};

export const views: readonly ViewDefinition[] = [
  {
    name: "around",
    scope: "btree",
    shows: "neighbours",
    detail: "summary",
    direction: "LR",
    tab: "1. 周り",
    title: "モジュールの関係の図: B+Tree と、境界のモジュール",
    question: "B+Tree をどのモジュールが使い、B+Tree はどのモジュールに頼るか",
  },
  {
    name: "inside",
    scope: "btree",
    shows: "parts",
    detail: "summary",
    direction: "TB",
    tab: "2. 中",
    title: "構成要素の関係の図: B+Tree の中",
    question: "木の形 (インデックス、ノード、レコード) と操作の位置 (カーソル) が、どう持ち合い、指し合うか",
  },
  {
    name: "node",
    scope: "btree.node",
    shows: "contents",
    detail: "full",
    direction: "LR",
    tab: "3. ノードの中",
    title: "中身の図: 1 つのノード (1 ページ) の中",
    question: "1 ページの中に何があり、それぞれ何を管理するか",
  },
];
