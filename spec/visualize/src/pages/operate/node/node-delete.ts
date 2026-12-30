import { visits } from "../simulate/trace";
import {
  chainOf,
  emptyPage,
  inSentence,
  nameText,
  nextOf,
  slotOf,
  startSlotOf,
  triesLastInsert,
  withLink,
  withSlot,
} from "./node-page";
import type { NodeTrace } from "./node-trace";

export const FEWEST_OWNED = 4;

function findRecord(trace: NodeTrace, key: number): void {
  const { sameDirection, lastInsert } = trace.page;
  const isHinted = triesLastInsert(trace.page);
  if (isHinted && key === lastInsert) {
    trace.show({
      text: `最後の挿入位置の隣を試し、${key} を見つける`,
      note: `右方向の挿入が ${sameDirection} 回続いているので、二分探索の前に、最後の挿入位置の隣を試す。${key} は最後に挿入したレコードなので、二分探索は要らない`,
      rules: [{ rule: "insert-hint" }],
      focus: { cursor: key, read: [key] },
    });
    return;
  }
  const slot = startSlotOf(trace.page, key);
  const { owner } = trace.page.slots[slot];
  const chain = chainOf(trace.page);
  trace.show({
    path: visits("search", "binary-search", "linear"),
    text: `${key} を探す`,
    note: `${isHinted ? `${key} は最後に挿入したレコードではないので、二分探索する。` : ""}所有者のキーが ${key} 以下の最後のスロットは、スロット ${slot}。${owner === key ? `その所有者が ${key}` : `その所有者の${inSentence(owner)}から順に辿ると、${key} が見つかる`}`,
    focus: { cursor: key, slots: [slot], read: chain.slice(chain.indexOf(owner), chain.indexOf(key) + 1) },
  });
}

/** Evens out a slot that owns too few records with the one above it, which has the larger keys. */
function balance(trace: NodeTrace, at: number): void {
  const { slots } = trace.page;
  const [slot, upper] = [slots[at], slots[at + 1]];
  const path = visits("node-delete", "below:yes", "balance");
  if (upper.owned > FEWEST_OWNED) {
    const moved = nextOf(trace.page, slot.owner);
    trace.page = withSlot(withSlot(trace.page, at, { owner: moved, owned: slot.owned + 1 }), at + 1, {
      owned: upper.owned - 1,
    });
    trace.show({
      path,
      text: "上隣のスロットから、レコードを 1 つ移す",
      note: `スロット ${at} は ${slot.owned} 個で、${FEWEST_OWNED} 個を下回る。スロット ${at + 1} は ${upper.owned} 個あるので、その先頭の ${nameText(moved)} をスロット ${at} の所有者にする。レコードは動かさない`,
      rules: [{ rule: "slot-balance", part: "rows.1" }],
      focus: { slots: [at, at + 1] },
    });
    return;
  }
  const merged = slot.owned + upper.owned;
  trace.page = {
    ...trace.page,
    slots: [...slots.slice(0, at), { ...upper, owned: merged }, ...slots.slice(at + 2)],
  };
  trace.show({
    path,
    text: "上隣のスロットとまとめる",
    note: `スロット ${at} は ${slot.owned} 個で、${FEWEST_OWNED} 個を下回る。スロット ${at + 1} は ${upper.owned} 個で、${FEWEST_OWNED} 個以下なので、2 つを ${merged} 個の 1 つのスロットにする`,
    rules: [{ rule: "slot-balance", part: "rows.2" }],
    focus: { slots: [at] },
  });
}

export function deleteRecord(trace: NodeTrace, key: number): void {
  findRecord(trace, key);
  if (trace.page.count === 1) {
    trace.page = { ...emptyPage, modified: trace.page.modified + 1 };
    trace.show({
      path: visits("node-delete", "only-record:yes", "recreate"),
      note: `${key} のほかにレコードが無いので、1 つずつ外さずに、レコードの領域とスロットを最初の状態に戻す`,
      rules: [{ rule: "recreate-keeps" }],
    });
    return;
  }

  trace.page = { ...trace.page, lastInsert: undefined, modified: trace.page.modified + 1 };
  trace.show({
    path: visits("node-delete", "only-record:no", "reset"),
    note: "変更回数が増えるので、このノードに位置を保存した走査は、保存した位置をそのまま使えないと分かる",
    rules: [{ rule: "last-insert-reset" }, { rule: "page-modify-count", part: "rows.レコードを消す" }],
    focus: { cursor: key },
  });

  const chain = chainOf(trace.page);
  const previous = chain[chain.indexOf(key) - 1];
  const next = nextOf(trace.page, key);
  const at = slotOf(trace.page, key);
  trace.page = withLink(trace.page, key, false);
  trace.show({
    path: visits("node-delete", "unlink"),
    note: `${inSentence(previous).trimStart()}の次を${inSentence(next)}にする。${key} は、どのレコードからもつながらなくなる`,
    focus: { cursor: previous },
  });

  const isOwner = trace.page.slots[at].owner === key;
  if (isOwner) {
    trace.page = withSlot(trace.page, at, { owner: previous });
    trace.show({
      path: visits("node-delete", "is-owner:yes", "shift-owner"),
      note: `スロット ${at} は ${key} を指しているので、直前の${inSentence(previous)}を指すようにする`,
      rules: [{ rule: "slot-owner" }],
      focus: { slots: [at] },
    });
  }

  const owned = trace.page.slots[at].owned - 1;
  trace.page = withSlot(trace.page, at, { owned });
  trace.show({
    path: visits("node-delete", ...(isOwner ? [] : ["is-owner:no"]), "owned"),
    note: `スロット ${at} の所有数は ${owned} 個になる`,
    rules: [{ rule: "owned-count" }],
    focus: { slots: [at] },
  });

  const { records, free, garbage, count } = trace.page;
  const freed = records.filter((record) => record.key === key).map(({ heapNumber }) => heapNumber);
  trace.page = { ...trace.page, records: records.filter((record) => record.key !== key), free: [...freed, ...free] };
  trace.show({
    path: visits("node-delete", "free"),
    note: `通し番号 ${freed[0]} の領域が、リストの 1 番目になる。次の挿入は、この領域から使う`,
    rules: [{ rule: "free-list-push" }],
    focus: { heapNumbers: freed },
  });

  trace.page = { ...trace.page, garbage: garbage + 1 };
  trace.show({
    path: visits("node-delete", "garbage"),
    note: `この画面のレコードはどれも同じ大きさなので、レコード ${garbage + 1} 個分になる`,
  });

  const isLast = at === trace.page.slots.length - 1;
  const isBelow = owned < FEWEST_OWNED;
  trace.page = { ...trace.page, count: count - 1 };
  trace.show({
    path: visits("node-delete", "count", ...(isBelow ? [] : ["below:no"])),
    text: "レコード数を 1 減らす",
    note: `レコード数は ${count - 1} になる${isBelow ? "" : `。スロット ${at} は ${owned} 個で、${FEWEST_OWNED} 個を下回らないので、ここで終わる`}`,
  });
  if (isBelow && !isLast) balance(trace, at);
  if (isBelow && isLast)
    trace.show({
      text: "末尾のスロットは、そのままにする",
      note: `スロット ${at} は ${owned} 個で、${FEWEST_OWNED} 個を下回る。末尾のスロットは 1 個から 8 個でよく、上隣のスロットも無いので、移すこともまとめることもしない`,
      rules: [{ rule: "slot-owned-count" }],
      focus: { slots: [at] },
    });
}
