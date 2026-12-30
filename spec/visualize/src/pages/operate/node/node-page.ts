/** All records have the same size, so what is left of a page is a number of records. */
export const CAPACITY = 12;

/** The infimum has the number 0 and the supremum 1. */
export const FIRST_HEAP_NUMBER = 2;

export type RecordName = number | "infimum" | "supremum";
export type NodeRecord = { key: number; heapNumber: number; isLinked: boolean };
export type Slot = { owner: RecordName; owned: number };
export type Direction = "left" | "right" | "none";

export const directionNames: Record<Direction, string> = { left: "左", right: "右", none: "方向なし" };

export type NodePage = {
  /** In the order of the keys, with a record that is written and not linked yet, or unlinked and not freed yet. */
  records: readonly NodeRecord[];
  slots: readonly Slot[];
  /** How many places for records have been taken from the free space. */
  allocated: number;
  /** The heap numbers of the removed records, from the head of their list on. */
  free: readonly number[];
  /** The size of the removed records, in records. */
  garbage: number;
  count: number;
  lastInsert?: number;
  direction: Direction;
  sameDirection: number;
  modified: number;
};

export const emptyPage: NodePage = {
  records: [],
  slots: [
    { owner: "infimum", owned: 1 },
    { owner: "supremum", owned: 1 },
  ],
  allocated: 0,
  free: [],
  garbage: 0,
  count: 0,
  direction: "none",
  sameDirection: 0,
  modified: 1,
};

export const nameText = (name: RecordName): string =>
  name === "infimum" ? "下端レコード" : name === "supremum" ? "上端レコード" : String(name);

/** The name inside a sentence, where a number stands apart from the words around it. */
export const inSentence = (name: RecordName): string => (typeof name === "number" ? ` ${name} ` : nameText(name));

const rankOf = (name: RecordName): number =>
  name === "infimum" ? Number.NEGATIVE_INFINITY : name === "supremum" ? Number.POSITIVE_INFINITY : name;

/** The records from the infimum to the supremum, in the order of the links. */
export const chainOf = ({ records }: NodePage): RecordName[] => [
  "infimum",
  ...records.filter(({ isLinked }) => isLinked).map(({ key }) => key),
  "supremum",
];

/** The slot whose records the key is, or would be, among. */
export const slotOf = ({ slots }: NodePage, key: number): number =>
  slots.findIndex(({ owner }) => key <= rankOf(owner));

/** The last record that is not larger than the key. */
export const cursorOf = (page: NodePage, key: number): RecordName =>
  chainOf(page).findLast((name) => rankOf(name) <= key) ?? "infimum";

/** The last slot whose owner is not larger than the key, where the walk along the records starts. */
export const startSlotOf = ({ slots }: NodePage, key: number): number =>
  slots.findLastIndex(({ owner }) => rankOf(owner) <= key);

/** InnoDB takes more than this many inserts in a row to the right as a sign that the next one goes there too. */
const FEW_IN_A_ROW = 3;

/** Whether a search in the mode LE tries the place next to the last insert before the binary search. */
export const triesLastInsert = ({ direction, sameDirection, lastInsert }: NodePage): boolean =>
  direction === "right" && sameDirection > FEW_IN_A_ROW && lastInsert !== undefined;

export const nextOf = (page: NodePage, name: RecordName): RecordName => {
  const chain = chainOf(page);
  return chain[chain.indexOf(name) + 1] ?? "supremum";
};

export const isFull = ({ allocated, free }: NodePage): boolean => allocated === CAPACITY && free.length === 0;

export const hasKey = ({ records }: NodePage, key: number): boolean => records.some((record) => record.key === key);

export const withSlot = (page: NodePage, at: number, change: Partial<Slot>): NodePage => ({
  ...page,
  slots: page.slots.map((slot, index) => (index === at ? { ...slot, ...change } : slot)),
});

export const withLink = (page: NodePage, key: number, isLinked: boolean): NodePage => ({
  ...page,
  records: page.records.map((record) => (record.key === key ? { ...record, isLinked } : record)),
});
