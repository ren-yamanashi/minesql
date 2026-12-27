import { splitPointOf } from "../../operate/simulate/split-point";
import type { TreeNode } from "../../operate/tree";

/** A full node, the key inserted into it last and the key that no longer fits. */
export type Full = { records: number[]; last: number; key: number };

export type Divided = { left: number[]; right: number[]; newSide: "left" | "right" };

/** The index that the new key takes among the records. */
export function placeOf({ records, key }: Full): number {
  const at = records.findIndex((one) => one > key);
  return at < 0 ? records.length : at;
}

/** Both nodes after the split, with the new key in the one it goes to. */
export function divide(full: Full): Divided {
  const { records, last, key } = full;
  const node: TreeNode = {
    id: "full",
    page: 0,
    level: 0,
    records: records.map((one) => ({ key: one })),
    lastInsert: { key: last },
    holes: [],
    lost: 0,
    modified: 0,
  };
  const { side, cut, leadsRight } = splitPointOf(node, placeOf(full), key);
  const left = records.slice(0, cut);
  const right = records.slice(cut);
  const goesRight = leadsRight || key >= right[0];
  const withKey = (keys: number[]) => [...keys, key].sort((a, b) => a - b);
  return { left: goesRight ? left : withKey(left), right: goesRight ? withKey(right) : right, newSide: side };
}
