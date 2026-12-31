import type { Conditions } from "./server";

export type Example = { title: string; conditions: Conditions };

/** An INSERT of one row outside of a BEGIN, with the increment that the server passes by default. */
const plain: Conditions = { statement: "insert", increment: 1, isInBegin: false, ending: "commit" };

export const examples: readonly Example[] = [
  { title: "1 行の INSERT", conditions: plain },
  { title: "3 行の INSERT", conditions: { ...plain, statement: "insert-many" } },
  { title: "増分が 10 の INSERT", conditions: { ...plain, increment: 10 } },
  { title: "値を明示した INSERT", conditions: { ...plain, statement: "insert-explicit" } },
  { title: "値を予約する行と明示した行の INSERT", conditions: { ...plain, statement: "insert-mixed", increment: 10 } },
  { title: "重複キーのエラー", conditions: { ...plain, statement: "insert-duplicate" } },
  { title: "UPDATE", conditions: { ...plain, statement: "update" } },
  { title: "DELETE", conditions: { ...plain, statement: "delete" } },
  { title: "BEGIN の中の UPDATE をコミットする", conditions: { ...plain, statement: "update", isInBegin: true } },
  {
    title: "BEGIN の中の INSERT をロールバックする",
    conditions: { ...plain, statement: "insert-many", isInBegin: true, ending: "rollback" },
  },
  {
    title: "BEGIN の中の重複キーのエラー",
    conditions: { ...plain, statement: "insert-duplicate", isInBegin: true },
  },
];
