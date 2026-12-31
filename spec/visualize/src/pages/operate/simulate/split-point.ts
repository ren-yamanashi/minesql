import type { RuleRef } from "../model-text";
import { type Key, sizeOf, type TreeNode, type TreeRecord } from "../tree";
import { keyText } from "./search";

export type SplitPoint = {
  /** Where the new node stands. */
  side: "left" | "right";
  /** The records from this index on stand in the right node after the split. */
  cut: number;
  /** The new record becomes the first one of the right node. */
  leadsRight: boolean;
  note: string;
  rules: RuleRef[];
};

/** `at` is the index the new record would take in the full node. */
export function splitPointOf({ records, lastInsert }: TreeNode, at: number, key: Key): SplitPoint {
  const name = keyText(key);
  const last = lastInsert?.key;
  if (last !== undefined && records[at - 1]?.key === last) return toRight(records, at, name, keyText(last));
  if (last !== undefined && records[at]?.key === last) return toLeft(records, at, name, keyText(last));
  const nth = Math.floor((records.length + 2) / 2);
  const reason =
    last === undefined ? "このノードには最後の挿入位置が無い" : `${name} は最後の挿入 ${keyText(last)} の隣ではない`;
  return {
    side: "right",
    cut: nth - 1,
    leadsRight: false,
    note: `${reason}。(${records.length} + 2) / 2 = ${nth} なので、${nth} 番目の ${keyText(records[nth - 1].key)} から後ろを右の新しいノードへ移す`,
    rules: [{ rule: "split-direction", part: "otherwise" }, { rule: "split-middle" }],
  };
}

/** Where a second split divides the node, after the first one has left too little room for the record. */
export function splitPointBySize({ records }: TreeNode, at: number, record: TreeRecord): SplitPoint {
  const all = records.toSpliced(at, 0, record);
  const half = all.reduce((cells, one) => cells + sizeOf(one), 0) / 2;
  let count = 0;
  for (let cells = 0; cells < half; count += 1) cells += sizeOf(all[count]);
  const leadsRight = count === at;
  return {
    side: "right",
    cut: count > at ? count - 1 : count,
    leadsRight,
    note: `${keyText(record.key)} を含めたレコードの合計は ${half * 2} マスなので、前から足して半分に達する位置で分ける。${keyText(all[count].key)} から後ろを右の新しいノードに置く`,
    rules: [{ rule: "split-retry" }],
  };
}

function toRight(records: TreeNode["records"], at: number, name: string, last: string): SplitPoint {
  const reason = `${name} は最後の挿入 ${last} の直後なので右方向`;
  if (records.length - at >= 2) {
    return {
      side: "right",
      cut: at + 1,
      leadsRight: false,
      note: `${reason}。後ろに 2 件以上あるので、${keyText(records[at + 1].key)} から後ろを右の新しいノードへ移す`,
      rules: [
        { rule: "split-direction", part: "cases.1" },
        { rule: "split-right-position", part: "cases.1" },
      ],
    };
  }
  const moved = records.length > at ? `。後ろの ${keyText(records[at].key)} も移す` : "";
  return {
    side: "right",
    cut: at,
    leadsRight: true,
    note: `${reason}。${name} を右の新しいノードの先頭に置く${moved}`,
    rules: [
      { rule: "split-direction", part: "cases.1" },
      { rule: "split-right-position", part: "otherwise" },
    ],
  };
}

function toLeft(records: TreeNode["records"], at: number, name: string, last: string): SplitPoint {
  const isInside = at >= 2;
  const cut = isInside ? at - 1 : at;
  const rest =
    cut === 0
      ? "移すレコードは無く、左に新しいノードを作る"
      : `${keyText(records[cut].key)} から後ろを残し、その前を左の新しいノードへ移す`;
  return {
    side: "left",
    cut,
    leadsRight: false,
    note: `${name} は最後の挿入 ${last} の直前なので左方向。${rest}`,
    rules: [
      { rule: "split-direction", part: "cases.2" },
      { rule: "split-left-position", part: isInside ? "cases.1" : "otherwise" },
    ],
  };
}
