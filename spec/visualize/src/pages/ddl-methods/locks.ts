/** What an ALTER TABLE lets the other transactions do to the table. */
export type Operations = "all" | "read" | "none";

export const OPERATION_TEXTS: Readonly<Record<Operations, string>> = {
  all: "読み取りと書き込み",
  read: "読み取りだけ",
  none: "どちらも許さない",
};

export const LOCKS = ["NONE", "SHARED", "EXCLUSIVE"] as const;
export type Lock = (typeof LOCKS)[number];

/** What each value of LOCK lets the other transactions do. DEFAULT lets them do all that the ALTER TABLE allows. */
const LET: Readonly<Record<Lock, Operations>> = { NONE: "all", SHARED: "read", EXCLUSIVE: "none" };

export type Maker = {
  name: string;
  /** What makes the way allow less. */
  when?: string;
  allowed: Exclude<Operations, "none">;
  /** Whether a value of LOCK holds for a time of the ALTER TABLE. INSTANT has no such time. */
  isLockable: boolean;
  note?: string;
};

export const makers: readonly Maker[] = [
  { name: "INSTANT", allowed: "all", isLockable: false },
  { name: "INPLACE", allowed: "all", isLockable: true },
  {
    name: "INPLACE",
    when: "足した AUTO_INCREMENT のカラムをキーに含むインデックスがある",
    allowed: "read",
    isLockable: true,
  },
  {
    name: "COPY",
    allowed: "read",
    isLockable: true,
    note: "ADD FOREIGN KEY は、参照先のテーブルにも、読み取りだけを許す",
  },
];

/** What the ALTER TABLE lets the other transactions do under the value of LOCK, or an error. */
export const operationsUnder = (lock: Lock, { allowed }: Maker): Operations | "error" =>
  LET[lock] === "all" && allowed === "read" ? "error" : LET[lock];
