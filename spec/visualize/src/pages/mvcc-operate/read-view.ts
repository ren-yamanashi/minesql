/** What decides the changes that a Consistent Read sees. */
export type ReadView = {
  /** The ID of the transaction that made it, or 0. */
  creator: number;
  /** Every ID under this is visible: the smallest of `active`, or `hiddenFrom` without one. */
  visibleBelow: number;
  /** No ID from this on is visible: the next ID when the view was made. */
  hiddenFrom: number;
  /** The IDs of the other transactions that were in progress, from the smallest. */
  active: readonly number[];
  /** The purge reads no undo log with this transaction number or a larger one. */
  numberLimit: number;
};

export function makeView(creator: number, ids: readonly number[], counter: number): ReadView {
  const active = ids.filter((id) => id !== creator);
  // No commit is halfway between two steps, so every number under the next one is of a transaction that ended
  return { creator, visibleBelow: active[0] ?? counter, hiddenFrom: counter, active, numberLimit: counter };
}

/** The copy that the purge works with, to which the transaction that made the view is one in progress too. */
export function copyForPurge(view: ReadView): ReadView {
  if (view.creator === 0) return view;
  const active = [...view.active, view.creator].sort((one, other) => one - other);
  return { ...view, creator: 0, active, visibleBelow: Math.min(active[0], view.visibleBelow) };
}

/** Whether the view sees what the transaction wrote, with the row of the rule that says so and the reason. */
export function judge(view: ReadView, id: number): { isVisible: boolean; part?: string; why: string } {
  const { creator, visibleBelow, hiddenFrom, active } = view;
  if (id === creator) return { isVisible: true, part: "rows.1", why: "Read View を作ったトランザクション自身の ID" };
  if (id < visibleBelow) return { isVisible: true, part: "rows.1", why: `必ず見える上限 ${visibleBelow} より小さい` };
  if (id >= hiddenFrom) return { isVisible: false, part: "rows.2", why: `見えない下限 ${hiddenFrom} 以上` };
  if (active.length === 0) return { isVisible: true, part: "rows.3", why: "進行中の ID の一覧が空" };
  if (active.includes(id)) return { isVisible: false, why: `進行中の ID の一覧 [${active.join(", ")}] にある` };
  return { isVisible: true, part: "rows.4", why: `進行中の ID の一覧 [${active.join(", ")}] に無い` };
}
