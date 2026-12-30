import * as fc from "fast-check";
import { describe, expect, it } from "vite-plus/test";
import { btreeModel } from "../../../model/model";
import { ruleTitle } from "../rule-title";
import { isInModel, missingEdges } from "../testing/model-checks";
import { chainOf, emptyPage, type NodePage } from "./node-page";
import { nodeExamples, type NodeOperation, pageAfter, refusalOf, runInNode } from "./node-run";
import type { NodeFrame } from "./node-trace";

const keysOf = (page: NodePage): number[] => page.records.map(({ key }) => key);

const ownedOf = (page: NodePage): number[] => page.slots.map(({ owned }) => owned);

const insertAll = (...keys: number[]): NodeOperation[] => keys.map((key) => ({ kind: "insert", key }));

/** What breaks the shape of a page between two operations, or nothing. */
function problemsOf(page: NodePage): string[] {
  const { records, slots, allocated, free, garbage, count } = page;
  const problems: string[] = [];
  if (records.some(({ isLinked }) => !isLinked)) problems.push("a record is not linked");
  if (records.some(({ key }, at) => at > 0 && key <= records[at - 1].key)) problems.push("the keys are not in order");
  if (count !== records.length) problems.push("the count is wrong");
  if (garbage !== free.length) problems.push("the size of the removed records is wrong");
  const places = [...records.map(({ heapNumber }) => heapNumber), ...free].sort((a, b) => a - b);
  if (places.join() !== Array.from({ length: allocated }, (_, at) => at + 2).join())
    problems.push("a place is lost or used twice");

  const chain = chainOf(page);
  let before = -1;
  slots.forEach(({ owner, owned }, at) => {
    const place = chain.indexOf(owner);
    if (place - before !== owned) problems.push(`slot ${at} owns ${place - before} records and says ${owned}`);
    before = place;
    const isLast = at === slots.length - 1;
    const [least, most] = at === 0 ? [1, 1] : [isLast ? 1 : 4, 8];
    if (owned < least || owned > most) problems.push(`slot ${at} owns ${owned} records`);
  });
  if (slots[0].owner !== "infimum" || slots.at(-1)?.owner !== "supremum") problems.push("an end has no slot");
  return problems;
}

/** More inserts in a row than this make a search try next to the last insert (PAGE_N_DIRECTION in page0cur.cc). */
const FEW_IN_A_ROW = 3;

/** Whether the inserts went on to the right for long enough that a search tries next to the last one, which a delete forgets. */
const triesHint = ({ direction, sameDirection, lastInsert }: NodePage): boolean =>
  direction === "right" && sameDirection > FEW_IN_A_ROW && lastInsert !== undefined;

const namesHint = (frames: readonly NodeFrame[]): boolean =>
  frames.some(({ rules = [] }) => rules.some(({ rule }) => rule === "insert-hint"));

type Step = { before: NodePage; operation: NodeOperation; frames: NodeFrame[]; after: NodePage };

/** What holds for each operation on each page. */
const PROPERTIES: Record<string, (step: Step) => void> = {
  "keeps the records in order, and the slots at their sizes": ({ after }) => {
    expect(problemsOf(after)).toEqual([]);
  },

  "changes the records as a set does": ({ before, operation: { kind, key }, after }) => {
    const others = keysOf(before).filter((one) => one !== key);
    expect(keysOf(after)).toEqual(kind === "insert" ? [...others, key].sort((a, b) => a - b) : others);
  },

  "leaves the other records where they lie": ({ before, operation: { key }, after }) => {
    const others = ({ records }: NodePage) => records.filter((record) => record.key !== key);
    expect(others(after)).toEqual(others(before));
  },

  "takes the place removed last before the free space": ({ before, operation, after }) => {
    if (operation.kind !== "insert") return;
    const place = after.records.find(({ key }) => key === operation.key)?.heapNumber;
    expect(place).toBe(before.free[0] ?? before.allocated + 2);
  },

  "finds the place next to the last insert when, and only when, the inserts go on to the right and the key belongs there":
    ({ before, operation: { key }, frames }) => {
      const place = keysOf(before).findLast((one) => one <= key);
      expect(namesHint(frames)).toBe(triesHint(before) && place === before.lastInsert);
    },

  "counts up the changes of the page for a delete only": ({ before, operation, after }) => {
    expect(after.modified - before.modified).toBe(operation.kind === "delete" ? 1 : 0);
  },

  "follows the edges of the flows of the model, and names rules the model has": ({ frames }) => {
    expect(missingEdges(frames)).toEqual([]);
    const refs = frames.flatMap(({ rules = [] }) => rules);
    expect(refs.filter((ref) => !isInModel(ref) || ruleTitle(ref.rule) === "")).toEqual([]);
  },
};

const KEYS = 20;
const anyKey = fc.integer({ min: 1, max: KEYS });

/**
 * An insert or a delete for each key, whichever the page can take. The first keys ascend, since keys in any order seldom
 * go on to the right. With fewer keys, or by the default size of about 10 keys at most, the lists seldom split or join a
 * slot that has another slot after its neighbor.
 */
const series = fc
  .tuple(
    fc.uniqueArray(anyKey, { maxLength: KEYS, size: "max" }),
    fc.array(anyKey, { minLength: 1, maxLength: 60, size: "max" }),
  )
  .map(([first, rest]) => [...first.toSorted((one, other) => one - other), ...rest]);

function stepsOf(keys: readonly number[]): Step[] {
  let page = emptyPage;
  return keys.flatMap((key) => {
    const operation = (["insert", "delete"] as const)
      .map((kind) => ({ kind, key }))
      .find((one) => refusalOf(page, one) === undefined);
    if (operation === undefined) return [];
    const before = page;
    const frames = runInNode(before, operation);
    page = frames.at(-1)?.page ?? before;
    return [{ before, operation, frames, after: page }];
  });
}

describe("runInNode", () => {
  it.each(Object.entries(PROPERTIES))("%s, after any series of changes", async (_, holds) => {
    await fc.assert(
      // GIVEN
      fc.property(series, (keys) => {
        // WHEN
        const steps = stepsOf(keys);

        // THEN
        steps.forEach(holds);
      }),
      { numRuns: 300 },
    );
  });

  it("splits a slot of 9 records into 4 and 5", () => {
    // GIVEN
    const page = pageAfter(emptyPage, insertAll(10, 20, 30, 40, 50, 60, 70));

    // WHEN
    const after = pageAfter(page, insertAll(45));

    // THEN
    expect(ownedOf(page)).toEqual([1, 8]);
    expect(after.slots).toEqual([
      { owner: "infimum", owned: 1 },
      { owner: 40, owned: 4 },
      { owner: "supremum", owned: 5 },
    ]);
  });

  it.each([
    { name: "moves a record from an upper slot of 5", removed: [10], owned: [1, 4, 4], owner: 50 },
    { name: "joins with an upper slot of 4", removed: [10, 20], owned: [1, 7], owner: "supremum" },
    { name: "joins with a last slot of fewer than 4", removed: [80, 70, 10], owned: [1, 6], owner: "supremum" },
    { name: "leaves the last slot with fewer than 4", removed: [80, 70], owned: [1, 4, 3], owner: 40 },
    { name: "hands the slot of a removed owner to the record before it", removed: [40], owned: [1, 4, 4], owner: 50 },
  ])("$name", ({ removed, owned, owner }) => {
    // GIVEN
    const page = pageAfter(emptyPage, insertAll(10, 20, 30, 40, 50, 60, 70, 80));

    // WHEN
    const after = pageAfter(
      page,
      removed.map((key) => ({ kind: "delete", key })),
    );

    // THEN
    expect(ownedOf(after)).toEqual(owned);
    expect(after.slots[1].owner).toBe(owner);
  });

  it.each([
    { name: "the first insert", keys: [50], direction: "none", sameDirection: 0 },
    { name: "inserts right after the last one", keys: [50, 60, 70], direction: "right", sameDirection: 2 },
    { name: "inserts right before the last one", keys: [50, 40, 30], direction: "left", sameDirection: 2 },
    { name: "an insert away from the last one", keys: [50, 60, 70, 10], direction: "none", sameDirection: 0 },
    { name: "a turn back", keys: [50, 60, 55], direction: "none", sameDirection: 0 },
  ])("records the direction of $name", ({ keys, direction, sameDirection }) => {
    // GIVEN
    const operations = insertAll(...keys);

    // WHEN
    const after = pageAfter(emptyPage, operations);

    // THEN
    expect(after).toMatchObject({ direction, sameDirection, lastInsert: keys.at(-1) });
  });

  it("makes the page anew when its only record goes", () => {
    // GIVEN
    const page = pageAfter(emptyPage, insertAll(10));

    // WHEN
    const after = pageAfter(page, [{ kind: "delete", key: 10 }]);

    // THEN
    expect(after).toEqual({ ...emptyPage, modified: 2 });
  });

  it.each([
    ["45 を挿入してスロットを分割", "split-slot"],
    ["スロットの所有者の 40 を削除", "shift-owner"],
    ["最後の 1 件を削除", "recreate"],
  ])("passes the step that the example is for: %s", (title, step) => {
    // GIVEN
    const example = nodeExamples.find((one) => one.title === title);

    // WHEN
    const frames = example === undefined ? [] : runInNode(example.page, example.operation);

    // THEN
    expect(frames.flatMap(({ path }) => path.map((visit) => visit.step))).toContain(step);
  });

  it.each([
    ["削除で空いた領域に 45 を挿入", { rule: "insert-space", part: "cases.1" }],
    ["10 を削除して、上隣のスロットから 1 つ移す", { rule: "slot-balance", part: "rows.1" }],
    ["20 を削除して、上隣のスロットとまとめる", { rule: "slot-balance", part: "rows.2" }],
  ])("follows the case that the example is for: %s", (title, ref) => {
    // GIVEN
    const example = nodeExamples.find((one) => one.title === title);

    // WHEN
    const frames = example === undefined ? [] : runInNode(example.page, example.operation);

    // THEN
    expect(frames.flatMap(({ rules = [] }) => rules)).toContainEqual(ref);
  });

  it("passes every step of the flows of the model inside a node, and every answer that leads on", async () => {
    // GIVEN
    const flows = Object.entries(btreeModel.flows).filter(([flow]) => flow.startsWith("node-"));
    const expected = flows.flatMap(([flow, { steps }]) =>
      Object.entries(steps).flatMap(([step, { kind }]) =>
        kind === "decision" ? [`${flow}.${step}:yes`, `${flow}.${step}:no`] : [`${flow}.${step}`],
      ),
    );
    const samples = await fc.sample(series, { seed: 1, numRuns: 100 });

    // WHEN
    const visits = samples.flatMap((keys) => stepsOf(keys).flatMap(({ frames }) => frames.flatMap(({ path }) => path)));
    const passed = new Set(
      visits.map(({ flow, step, answer }) => (answer === undefined ? `${flow}.${step}` : `${flow}.${step}:${answer}`)),
    );

    // THEN
    expect(expected.length).toBeGreaterThan(0);
    expect(expected.filter((step) => !passed.has(step))).toEqual([]);
  });

  it("splits and joins slots that have another slot after them in the lists of one run of a property", async () => {
    // GIVEN the same lists every time
    const samples = await fc.sample(series, { seed: 1, numRuns: 300 });
    const ownersOf = ({ slots }: NodePage) => slots.map(({ owner }) => owner);

    // WHEN
    const steps = samples.flatMap(stepsOf).map(({ before, after }) => [ownersOf(before), ownersOf(after)]);
    const splits = steps.filter(
      ([before, after]) =>
        after.length > before.length && after.findIndex((owner) => !before.includes(owner)) < before.length - 1,
    );
    const joins = steps.filter(
      ([before, after]) =>
        after.length < before.length && before.findIndex((owner) => !after.includes(owner)) < before.length - 2,
    );

    // THEN
    expect(splits.length).toBeGreaterThan(0);
    expect(joins.length).toBeGreaterThan(0);
  });

  it("goes on to the right, with a key next to the last insert and with one elsewhere, in the lists of one run of a property", async () => {
    // GIVEN the same lists every time
    const samples = await fc.sample(series, { seed: 1, numRuns: 300 });

    // WHEN
    const inserts = samples
      .flatMap(stepsOf)
      .filter(({ before, operation }) => operation.kind === "insert" && triesHint(before));
    const found = inserts.filter(({ frames }) => namesHint(frames));

    // THEN
    expect(found.length).toBeGreaterThan(0);
    expect(inserts.length - found.length).toBeGreaterThan(0);
  });

  it.each([
    { name: "3 inserts in a row to the right", keys: [1, 2, 3, 4], isTried: false },
    { name: "4 inserts in a row to the right", keys: [1, 2, 3, 4, 5], isTried: true },
  ])("tries next to the last insert or not after $name", ({ keys, isTried }) => {
    // GIVEN
    const page = pageAfter(emptyPage, insertAll(...keys));

    // WHEN
    const frames = runInNode(page, { kind: "insert", key: 10 });

    // THEN
    expect(page.sameDirection).toBe(keys.length - 1);
    expect(namesHint(frames)).toBe(isTried);
  });

  it("does not try next to the last insert after a delete, which leaves the page without one", () => {
    // GIVEN
    const page = pageAfter(emptyPage, [...insertAll(1, 2, 3, 4, 5), { kind: "delete", key: 1 }]);

    // WHEN
    const frames = runInNode(page, { kind: "insert", key: 1 });

    // THEN
    expect(page).toMatchObject({ direction: "right", sameDirection: 4 });
    expect(namesHint(frames)).toBe(false);
  });

  it("ends the example of the last slot by leaving it with 3 records", () => {
    // GIVEN
    const example = nodeExamples.find(({ title }) => title === "70 を削除しても、末尾のスロットは均さない");

    // WHEN
    const last = example && runInNode(example.page, example.operation).at(-1);

    // THEN
    expect(last?.text).toBe("末尾のスロットは、そのままにする");
    expect(last && ownedOf(last.page)).toEqual([1, 4, 3]);
  });

  it("skips the binary search after inserts in a row to the right", () => {
    // GIVEN
    const page = pageAfter(emptyPage, insertAll(10, 20, 30, 40, 50));

    // WHEN
    const frames = runInNode(page, { kind: "insert", key: 60 });

    // THEN
    expect(frames[0].rules).toEqual([{ rule: "insert-hint" }]);
  });

  it("skips the binary search for a delete of the last insert only, after inserts in a row to the right", () => {
    // GIVEN
    const page = pageAfter(emptyPage, insertAll(10, 20, 30, 40, 50));

    // WHEN
    const [last, other] = [50, 40].map((key) => runInNode(page, { kind: "delete", key })[0]);

    // THEN
    expect(last.rules).toEqual([{ rule: "insert-hint" }]);
    expect(last.path).toEqual([]);
    expect(other.rules).toBeUndefined();
    expect(other.path.map(({ step }) => step)).toEqual(["binary-search", "linear"]);
  });
});
