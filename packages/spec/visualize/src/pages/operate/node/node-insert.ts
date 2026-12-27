import { visits } from "../simulate/trace";
import {
  chainOf,
  cursorOf,
  type Direction,
  FIRST_HEAP_NUMBER,
  inSentence,
  nextOf,
  type NodePage,
  type RecordName,
  slotOf,
  startSlotOf,
  withLink,
  withSlot,
} from "./node-page";
import type { NodeTrace } from "./node-trace";

export const MOST_OWNED = 8;
/** InnoDB takes more than this many inserts in a row to the right as a sign that the next one goes there too. */
const FEW_IN_A_ROW = 3;

const DIRECTIONS: Record<Direction, string> = { left: "左", right: "右", none: "方向なし" };

function findPlace(trace: NodeTrace, key: number): RecordName {
  const { page } = trace;
  const cursor = cursorOf(page, key);
  const isHinted = page.direction === "right" && page.sameDirection > FEW_IN_A_ROW && page.lastInsert !== undefined;
  if (isHinted && cursor === page.lastInsert) {
    trace.show({
      text: `最後の挿入位置の隣を試し、${key} を挿入する位置を見つける`,
      note: `右方向の挿入が ${page.sameDirection} 回続いているので、二分探索の前に、最後に挿入した ${cursor} の隣を試す。${key} は ${cursor} とその次の${inSentence(nextOf(page, cursor))}の間に入るので、二分探索は要らない`,
      rules: [{ rule: "insert-hint" }],
      focus: { cursor, read: [cursor] },
    });
    return cursor;
  }
  const slot = startSlotOf(page, key);
  const { owner } = page.slots[slot];
  const chain = chainOf(page);
  trace.show({
    path: visits("search", "binary-search", "linear"),
    text: `${key} を挿入する位置を探す`,
    note: `${isHinted ? "最後の挿入位置の隣には入らないので、二分探索する。" : ""}所有者のキーが ${key} 以下の最後のスロットは、スロット ${slot}。その所有者の${inSentence(owner)}から順に辿り、${key} 以下で最も大きい${inSentence(cursor)}にカーソルを置く`,
    focus: { cursor, slots: [slot], read: chain.slice(chain.indexOf(owner), chain.indexOf(cursor) + 1) },
  });
  return cursor;
}

function takeSpace(trace: NodeTrace): number {
  const { page } = trace;
  const isReused = page.free.length > 0;
  const heapNumber = isReused ? page.free[0] : page.allocated + FIRST_HEAP_NUMBER;
  trace.page = isReused
    ? { ...page, free: page.free.slice(1), garbage: page.garbage - 1 }
    : { ...page, allocated: page.allocated + 1 };
  trace.show({
    path: visits("node-insert", "space"),
    text: isReused
      ? "削除で空いたレコードのリストの先頭から、新しいレコードの領域を取る"
      : "空き領域から、新しいレコードの領域を取る",
    note: isReused
      ? `リストの先頭を次に進める。新しいレコードは、この領域の通し番号 ${heapNumber} を引き継ぐ`
      : `削除で空いた領域が無いので、空き領域の先頭を進めて取る。通し番号は ${heapNumber} になる`,
    rules: [{ rule: "insert-space", part: isReused ? "cases.1" : "cases.2" }],
    focus: { heapNumbers: [heapNumber] },
  });
  return heapNumber;
}

function directionOf(page: NodePage, key: number, cursor: RecordName) {
  if (page.lastInsert === undefined) return { direction: "none", part: "cases.1" } as const;
  if (cursor === page.lastInsert && page.direction !== "left") return { direction: "right", part: "cases.2" } as const;
  if (nextOf(page, key) === page.lastInsert && page.direction !== "right")
    return { direction: "left", part: "cases.3" } as const;
  return { direction: "none", part: "otherwise" } as const;
}

function splitSlot(trace: NodeTrace, at: number): void {
  const { slots } = trace.page;
  const chain = chainOf(trace.page);
  const { owner, owned } = slots[at];
  const half = Math.floor(owned / 2);
  const newOwner = chain[chain.indexOf(slots[at - 1].owner) + half];
  trace.page = {
    ...trace.page,
    slots: [
      ...slots.slice(0, at),
      { owner: newOwner, owned: half },
      { owner, owned: owned - half },
      ...slots.slice(at + 1),
    ],
  };
  trace.show({
    path: visits("node-insert", "exceeds:yes", "split-slot"),
    note: `${owned} 個になったので、前の ${half} 個を新しいスロット ${at} に、残りの ${owned - half} 個をスロット ${at + 1} に分ける。レコードは動かさず、${half} 番目の ${newOwner} を新しいスロットの所有者にする`,
    rules: [{ rule: "slot-split" }],
    focus: { slots: [at, at + 1] },
  });
}

export function insertRecord(trace: NodeTrace, key: number): void {
  const cursor = findPlace(trace, key);
  const heapNumber = takeSpace(trace);

  const records = [...trace.page.records, { key, heapNumber, isLinked: false }].sort((a, b) => a.key - b.key);
  trace.page = { ...trace.page, records };
  trace.show({
    path: visits("node-insert", "write"),
    note: `通し番号 ${heapNumber} の領域に ${key} を書く。どのレコードからもつながっていないので、まだ検索では見つからない`,
    focus: { cursor, heapNumbers: [heapNumber] },
  });

  const next = nextOf(trace.page, cursor);
  trace.page = withLink(trace.page, key, true);
  trace.show({
    path: visits("node-insert", "link"),
    note: `${key} の次を${inSentence(next)}に、${inSentence(cursor).trimStart()}の次を ${key} にする。ほかのレコードは動かさないので、領域の並びはキーの順にならない`,
    rules: [{ rule: "insert-link" }],
    focus: { cursor },
  });

  trace.page = { ...trace.page, count: trace.page.count + 1 };
  trace.show({ path: visits("node-insert", "count"), note: `レコード数は ${trace.page.count} になる` });

  const { lastInsert, sameDirection } = trace.page;
  const { direction, part } = directionOf(trace.page, key, cursor);
  const inARow = direction === "none" ? 0 : sameDirection + 1;
  trace.page = { ...trace.page, lastInsert: key, direction, sameDirection: inARow };
  trace.show({
    path: visits("node-insert", "direction"),
    note: `${lastInsert === undefined ? "最後の挿入位置が無い" : `最後に挿入したのは ${lastInsert} な`}ので、${key} の挿入の方向は「${DIRECTIONS[direction]}」になる。同じ方向の挿入数は ${inARow}`,
    rules: [{ rule: "insert-direction", part }],
  });

  const at = slotOf(trace.page, key);
  const owned = trace.page.slots[at].owned + 1;
  const exceeds = owned > MOST_OWNED;
  trace.page = withSlot(trace.page, at, { owned });
  trace.show({
    path: visits("node-insert", "owner", ...(exceeds ? [] : ["exceeds:no"])),
    text: "新しいレコードを所有するスロットの、所有数を 1 増やす",
    note: `${key} はスロット ${at} の区間に入る。スロット ${at} の所有数は ${owned} 個で、上限の ${MOST_OWNED} 個を${exceeds ? "超える" : "超えない"}`,
    rules: [{ rule: "slot-owned-count" }],
    focus: { slots: [at] },
  });
  if (exceeds) splitSlot(trace, at);
}
