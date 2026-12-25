import type { Key, TreeRecord } from "./tree";

export const COUNT_ONLY = "ノードの空きは件数で数え、バイト数で決まる早めの分割と再編成は扱わない";
export const PAGES = "新しいノードは、希望したページ番号で確保できる";
export const BOUNDARY = "境界キーは、新しいノードの先頭に置くキー";

export const LEAF_PASSES = ["leaf-latch", "fits"];
export const TO_PESSIMISTIC = ["release", "tree-latch", "pessimistic", "sibling-latch", "reserve-extent", "is-root"];

export const leafRecords = (...keys: Key[]): TreeRecord[] => keys.map((key) => ({ key }));
