import type { Conditions } from "./server";

export type Example = { title: string; conditions: Conditions };

/** A scan of the range from its lower end, with nothing handed to the storage engine. */
const plain: Conditions = {
  isPoint: false,
  isBackward: false,
  hasCondition: false,
  wantsBuffer: false,
  isLocking: false,
  hasUnused: false,
};

export const examples: readonly Example[] = [
  { title: "範囲の走査", conditions: plain },
  { title: "1 点の範囲", conditions: { ...plain, isPoint: true } },
  { title: "インデックス条件を渡す", conditions: { ...plain, hasCondition: true } },
  { title: "レコードバッファを渡す", conditions: { ...plain, wantsBuffer: true } },
  { title: "逆順でレコードバッファを渡す", conditions: { ...plain, isBackward: true, wantsBuffer: true } },
  { title: "逆順でインデックス条件を渡す", conditions: { ...plain, isBackward: true, hasCondition: true } },
  { title: "ロック読み取り", conditions: { ...plain, isLocking: true } },
  { title: "テーブルキャッシュの開いたテーブルを使う", conditions: { ...plain, hasUnused: true } },
];
