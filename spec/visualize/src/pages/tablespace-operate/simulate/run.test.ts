import * as fc from "fast-check";
import { describe, expect, it } from "vite-plus/test";
import { isInRules, missingEdgesIn } from "../../operate/testing/model-checks";
import { examples } from "../examples";
import { flows, rules } from "../model-text";
import { ruleTitle } from "../rule-title";
import { DISK_EXTENTS, EXTENT, FRAG_LIMIT } from "../scale";
import {
  extentOf,
  fragsOf,
  freeExtents,
  hasDescriptorPage,
  ownerOfExtent,
  pagesOf,
  placeOfExtent,
  type SegmentName,
  type Space,
  startSpace,
  usedIn,
  usedPages,
} from "../space";
import { countFree, countKept, expectedPage, expectedRow, knownHint } from "../testing/by-rules";
import type { Request } from "./allocate";
import { after, canRun, freeablePages, type Operation, run } from "./run";
import type { Frame } from "./trace";

const NAMES = ["leaf", "branch"] as const;
const last = (frames: readonly Frame[]): Space => frames.at(-1)?.space as Space;
const pagesOfOwner = ({ owners }: Space, name: SegmentName): number[] =>
  Object.keys(owners)
    .map(Number)
    .filter((page) => owners[page] === name);
const newPages = (before: Space, now: Space): number[] =>
  Object.keys(now.owners)
    .map(Number)
    .filter((page) => before.owners[page] === undefined && now.owners[page] !== "management");
const ownedBy = (space: Space, name: SegmentName): number[] => {
  const segment = space.segments[name];
  return segment === undefined ? [] : [...segment.free, ...segment.notFull, ...segment.full];
};
const allocate = (
  hint: number,
  direction: Request["direction"] = "none",
  segment: SegmentName = "leaf",
): Operation => ({
  kind: "allocate",
  segment,
  hint,
  direction,
});
const times = (count: number, operation: Operation): Operation[] => Array.from({ length: count }, () => operation);
const rulesOf = (frames: readonly Frame[]): string[] =>
  frames.flatMap(({ rules: refs = [] }) =>
    refs.map(({ rule, part }) => (part === undefined ? rule : `${rule}/${part}`)),
  );
const partOf = (frames: readonly Frame[], id: string): string | undefined =>
  frames.flatMap(({ rules: refs = [] }) => refs).find(({ rule }) => rule === id)?.part;

/** Operations by numbers, so that the page to free is one that the segments have at that time. */
const steps = fc.array(
  fc.oneof(
    {
      weight: 16,
      arbitrary: fc.record({
        kind: fc.constant("allocate" as const),
        segment: fc.constantFrom(...NAMES),
        // One hint in two is the page that the request before got, as when a B+Tree grows in the order of the key
        hint: fc.option(fc.integer({ min: 0, max: DISK_EXTENTS * EXTENT - 1 })),
        direction: fc.constantFrom("none" as const, "up" as const, "down" as const),
      }),
    },
    { weight: 8, arbitrary: fc.record({ kind: fc.constant("free" as const), at: fc.nat(1000) }) },
    {
      weight: 3,
      arbitrary: fc.record({
        kind: fc.constant("reserve" as const),
        as: fc.constantFrom("normal" as const, "cleanup" as const),
        extents: fc.integer({ min: 1, max: 4 }),
      }),
    },
    { weight: 3, arbitrary: fc.constant({ kind: "release" as const }) },
    { weight: 1, arbitrary: fc.record({ kind: fc.constant("disk" as const), isFull: fc.boolean() }) },
  ),
  { maxLength: 120, size: "max" },
);

type Played = { before: Space; operation: Operation; frames: Frame[]; now: Space };

function play(list: typeof steps extends fc.Arbitrary<infer T> ? T : never): Played[] {
  const played: Played[] = [];
  let space = startSpace();
  let got = 0;
  for (const step of list) {
    let operation: Operation;
    if (step.kind === "allocate") {
      operation = { ...step, hint: step.hint ?? got };
    } else if (step.kind === "free") {
      const pages = freeablePages(space);
      operation = { kind: "free", page: pages[step.at % Math.max(pages.length, 1)] ?? 0 };
    } else {
      operation = step;
    }
    if (!canRun(space, operation)) continue;
    const frames = run(space, operation);
    const now = last(frames);
    got = newPages(space, now)[0] ?? got;
    played.push({ before: space, operation, frames, now });
    space = now;
  }
  return played;
}

/** Checks each operation of random lists of operations. */
const everyOperation = async (check: (played: Played) => void): Promise<void> =>
  await fc.assert(
    fc.property(steps, (list) => play(list).forEach(check)),
    { numRuns: 1000 },
  );

/** Checks the states that random lists of operations leave, with nothing reserved so that the B+Tree can be dropped. */
const everySpace = async (check: (space: Space) => void): Promise<void> =>
  await fc.assert(
    fc.property(steps, (list) => check({ ...(play(list).at(-1)?.now ?? startSpace()), reserved: undefined })),
    { numRuns: 300 },
  );

/** What the frames show that the model lacks, and the frames that say a result without being the last. */
const unknownIn = (frames: readonly Frame[]): unknown[] => [
  ...frames
    .flatMap(({ rules: shown = [] }) => shown)
    .filter((ref) => !isInRules(rules, ref) || ruleTitle(ref.rule) === ""),
  ...missingEdgesIn(flows, frames),
  ...frames.filter(({ result }, at) => (result !== undefined) !== (at === frames.length - 1)),
];

const has = (rule: string) => (played: Played) => rulesOf(played.frames).includes(rule);
const SCENES: Record<string, (played: Played) => boolean> = {
  "the page of a request is chosen by the case 1": has("allocate-page/cases.1"),
  "the page of a request is chosen by the case 2": has("allocate-page/cases.2"),
  "the page of a request is chosen by the case 3": has("allocate-page/cases.3"),
  "the page of a request is chosen by the case 4": has("allocate-page/cases.4"),
  "the page of a request is chosen by the case 5": has("allocate-page/cases.5"),
  "the page of a request is chosen by the case 6": has("allocate-page/cases.6"),
  "the page of a request is chosen by no case": has("allocate-page/otherwise"),
  "a frag page is from the extent of the hint": has("frag-page-choice/cases.1"),
  "a frag page is from the head of the FREE_FRAG list": has("frag-page-choice/otherwise"),
  "a hint is replaced": has("hint-replace"),
  "a fill initializes extent descriptors": has("descriptor-init"),
  "a fill finds no extent to initialize": ({ frames }) => frames.some((frame) => rulesOf([frame]).join(" ") === "fill"),
  "the extent of a descriptor page is lent": has("lend-search"),
  "the extent of a descriptor page is given back": ({ before, operation, now }) =>
    operation.kind === "free" &&
    NAMES.some((name) =>
      ownedBy(before, name).some((extent) => hasDescriptorPage(extent) && !ownedBy(now, name).includes(extent)),
    ),
  "an extent of a segment is given back": ({ before, operation, now }) =>
    operation.kind === "free" &&
    NAMES.some((name) =>
      ownedBy(before, name).some((extent) => !hasDescriptorPage(extent) && !ownedBy(now, name).includes(extent)),
    ),
  "a segment fills an extent": ({ before, now }) =>
    NAMES.some((name) => (now.segments[name]?.full.length ?? 0) > (before.segments[name]?.full.length ?? 0)),
  "a page of a full extent is freed": ({ before, operation, now }) =>
    operation.kind === "free" &&
    NAMES.some((name) => (now.segments[name]?.full.length ?? 0) < (before.segments[name]?.full.length ?? 0)),
  "a request is outside of the file": has("allocate-outside-file"),
  "the size of the file is rounded down": has("extend-size-round"),
  "the file grows by 1 extent": has("extend-ibd/cases.1"),
  "the file grows by 4 extents": has("extend-ibd/otherwise"),
  "a request gets no page": ({ before, operation, now }) =>
    operation.kind === "allocate" && newPages(before, now).length === 0,
  "a normal operation reserves": ({ operation, now }) =>
    operation.kind === "reserve" && operation.as === "normal" && now.reserved !== undefined,
  "a normal operation cannot reserve": ({ operation, now }) =>
    operation.kind === "reserve" && operation.as === "normal" && now.reserved === undefined,
  "a cleanup reserves what a normal operation could not": ({ before, operation, now }) =>
    operation.kind === "reserve" &&
    operation.as === "cleanup" &&
    now.reserved !== undefined &&
    last(run(before, { ...operation, as: "normal" })).reserved === undefined,
};

describe("run", () => {
  it("reaches every scene in the lists of one run of a property", async () => {
    // GIVEN the same lists every time
    const lists = await fc.sample(steps, { numRuns: 1000, seed: 1 });

    // WHEN
    const seen = new Set<string>();
    for (const list of lists) {
      for (const played of play(list)) {
        for (const [name, isIn] of Object.entries(SCENES)) if (isIn(played)) seen.add(name);
      }
    }

    // THEN
    expect(Object.keys(SCENES).filter((name) => !seen.has(name))).toEqual([]);
  });

  it("gives frag pages until the array of the inode is full, and then a page of an extent of its own", () => {
    // GIVEN
    const small = after(startSpace(), times(FRAG_LIMIT, allocate(0)));

    // WHEN
    const now = last(run(small, allocate(0)));

    // THEN
    expect(fragsOf(small.segments.leaf!)).toEqual([3, 4, 5, 6]);
    expect(ownedBy(small, "leaf")).toEqual([]);
    expect(newPages(small, now)).toEqual([8]);
    expect(ownedBy(now, "leaf")).toEqual([1]);
  });

  it("takes the frag page from the extent that it moves to the empty FREE_FRAG list", () => {
    // GIVEN the two segments have used all the pages of the extent 0
    const requests = [...times(FRAG_LIMIT, allocate(0)), allocate(0, "none", "branch")];
    const space = after(startSpace(), requests);

    // WHEN the fill also puts the extent 4 in the FREE_FRAG list, and then with a hint in a FREE extent
    const first = last(run(space, allocate(0, "none", "branch")));
    const freed = after(first, [
      { kind: "free", page: 8 },
      { kind: "disk", isFull: true },
    ]);
    const hinted = last(run({ ...freed, lists: { ...freed.lists, freeFrag: [] } }, allocate(28, "none", "branch")));

    // THEN
    expect(space.lists).toEqual({ free: [], freeFrag: [], fullFrag: [0] });
    expect(newPages(space, first)).toEqual([8]);
    expect(first.lists.freeFrag).toEqual([4, 1]);
    expect(newPages(freed, hinted)).toEqual([24]);
  });

  it("adds 4 extents to the FREE list in a fill, besides the extent of a descriptor page", () => {
    // GIVEN
    const space = after(startSpace(), times(FRAG_LIMIT, allocate(0)));

    // WHEN the segment owns the first of them
    const now = last(run(space, allocate(0)));

    // THEN
    expect(ownedBy(now, "leaf")).toEqual([1]);
    expect(now.lists).toEqual({ free: [2, 3, 5], freeFrag: [0, 4], fullFrag: [] });
  });

  it("says the values that a fill initializes the extent descriptors with", () => {
    // GIVEN
    const space = after(startSpace(), times(FRAG_LIMIT, allocate(0)));

    // WHEN
    const filled = run(space, allocate(0)).filter((frame) => rulesOf([frame]).includes("fill"));

    // THEN
    expect(filled.map(({ note }) => note)).toEqual([
      "extent 1、2、3、4、5 の extent 記述子を初期化する。segment ID は 0、状態は FREE、node は「なし」にする。ビットマップは全ビットを 1 にする。extent 1、2、3、5 を FREE リストに追加する。extent 4 は先頭が記述子ページなので、FREE_FRAG リストに登録する。フリーリミットは 48 に進む",
    ]);
    expect(filled.map((frame) => rulesOf([frame]))).toEqual([["fill", "descriptor-init", "no-page-number"]]);
  });

  it("shows no value of an extent descriptor when a fill finds no extent in the file", () => {
    // GIVEN a file of 2 extents that cannot grow, whose second extent the segment of the leaf nodes owns
    const reserve: Operation = { kind: "reserve", as: "normal", extents: 1 };
    const grown = after(startSpace(), [...times(2, allocate(0)), reserve, ...times(3, allocate(0))]);
    const space = after(grown, [{ kind: "disk", isFull: true }, allocate(0, "none", "branch")]);

    // WHEN the first extent has no free page either
    const filled = run(space, allocate(0, "none", "branch")).filter((frame) => rulesOf([frame]).includes("fill"));

    // THEN
    expect([space.size, space.limit, space.lists.free]).toEqual([2 * EXTENT, 2 * EXTENT, []]);
    expect(filled.map(({ note }) => note)).toEqual(["フリーリミットより先に、ファイルに収まる extent が無い"]);
    expect(filled.map((frame) => rulesOf([frame]))).toEqual([["fill"]]);
  });

  it("lends no extent that is not at the tail of the FREE_FRAG list", () => {
    // GIVEN the extent 4 with only its descriptor page used is before the extent 1 in the list
    const requests = [...times(FRAG_LIMIT, allocate(0)), ...times(2, allocate(0, "none", "branch"))];
    const space = after(startSpace(), requests);

    // WHEN
    const now = last(run(space, allocate(0)));

    // THEN
    expect(space.lists.freeFrag).toEqual([4, 1]);
    expect(newPages(space, now)).toEqual([16]);
  });

  it("owns no other extent when the unused pages are just the percent of the margin", () => {
    // GIVEN a segment that reserves the 8 pages of an extent and uses 7 of them
    const grown = after(startSpace(), times(FRAG_LIMIT + EXTENT - 1, allocate(0)));
    const space = after(
      grown,
      fragsOf(grown.segments.leaf!).map((page) => ({ kind: "free", page })),
    );

    // WHEN the hint is in a FREE extent
    const now = last(run(space, allocate(16)));

    // THEN
    expect(space.lists.free).toContain(2);
    expect(newPages(space, now)).toEqual([15]);
  });

  it("extends the file as far as the page that is outside of it", () => {
    // GIVEN a reserved operation has used the pages that it made sure of
    const requests = times(2, allocate(0));
    const space = after(startSpace(), [{ kind: "reserve", as: "normal", extents: 1 }, ...requests]);

    // WHEN
    const now = last(run(space, allocate(0)));

    // THEN
    expect([space.size, now.size]).toEqual([5, 6]);
    expect(newPages(space, now)).toEqual([5]);
  });

  it("replaces a hint outside the file even when it is before the limit", () => {
    // GIVEN a file of 5 pages, whose limit is 8
    const space = startSpace();

    // WHEN
    const [outside, inside] = [6, 4].map((hint) => run(space, allocate(hint)));

    // THEN
    expect([outside, inside].map((frames) => newPages(space, last(frames)))).toEqual([[3], [4]]);
    expect([outside, inside].map((frames) => rulesOf(frames).includes("hint-replace"))).toEqual([true, false]);
  });

  it("extends a file smaller than an extent only as far as the pages need", () => {
    // GIVEN
    const space = startSpace();

    // WHEN
    const sizes = [1, 2, 3].map((count) => after(space, times(count, allocate(0))).size);

    // THEN
    expect(sizes).toEqual([5, 6, 7]);
  });

  it("extends the file by 1 extent under 4 extents, and by 4 extents from there", () => {
    // GIVEN
    const small = after(startSpace(), times(FRAG_LIMIT + 1, allocate(0)));

    // WHEN
    const sizes = run(small, { kind: "reserve", as: "normal", extents: 4 }).map(({ space }) => space.size);
    const grown = run(after(startSpace(), times(FRAG_LIMIT, allocate(0))), allocate(0)).map(({ space }) => space.size);

    // THEN
    expect([...new Set(grown)]).toEqual([8, 16, 24, 32, 64]);
    expect([...new Set(sizes)]).toEqual([64, 96]);
  });

  it("rounds the size down to whole extents when it extends a file that the check of the pages made 9 pages", () => {
    // GIVEN a reserved operation used the last pages of the first extent but one
    const reserve: Operation = { kind: "reserve", as: "normal", extents: 1 };
    const pages = times(2, allocate(0));
    const space = after(startSpace(), [...pages, reserve, ...pages, { kind: "release" }]);

    // WHEN
    const frames = run(space, allocate(0));

    // THEN
    expect([...new Set(frames.map(({ space: { size } }) => size))]).toEqual([9, 16]);
    expect(rulesOf(frames)).toContain("extend-size-round");
  });

  it("gives the last page of a new extent when the direction is down", () => {
    // GIVEN
    const small = after(startSpace(), times(FRAG_LIMIT, allocate(0)));

    // WHEN
    const now = last(run(small, allocate(6, "down")));

    // THEN
    expect(newPages(small, now)).toEqual([15]);
  });

  it("lends the extent of a descriptor page, and takes it back when its other pages are free", () => {
    // GIVEN the leaf segment has used all but one page of the extent 1
    const space = after(startSpace(), [...times(FRAG_LIMIT, allocate(0)), ...times(EXTENT - 1, allocate(0))]);

    // WHEN
    const lent = last(run(space, allocate(0, "up")));
    const back = last(run(lent, { kind: "free", page: 33 }));

    // THEN
    expect(placeOfExtent(lent, 4)).toEqual({ segment: "leaf", list: "notFull" });
    expect(placeOfExtent(back, 4)).toEqual({ list: "freeFrag" });
  });

  it("replaces a hint outside the file or after the limit by 0", () => {
    // GIVEN
    const grown = after(startSpace(), times(FRAG_LIMIT + 1, allocate(0)));

    // WHEN
    const [outside, unready, known] = [90, 60, 20].map((hint) => rulesOf(run(grown, allocate(hint))));

    // THEN
    expect([outside, unready, known].map((one) => one.includes("hint-replace"))).toEqual([true, true, false]);
  });

  it("fails a normal reservation on a full disk where a cleanup succeeds", () => {
    // GIVEN 4 free extents in a file that cannot grow
    const space = after(startSpace(), [...times(FRAG_LIMIT + 1, allocate(0)), { kind: "disk", isFull: true }]);

    // WHEN
    const [normal, cleanup] = (["normal", "cleanup"] as const).map((as) =>
      last(run(space, { kind: "reserve", as, extents: 2 })),
    );

    // THEN
    expect([freeExtents(space), normal.reserved, cleanup.reserved]).toEqual([4, undefined, 2]);
  });

  it("frees the inode page once both segments are freed", () => {
    // GIVEN
    const space = after(startSpace(), times(FRAG_LIMIT + 3, allocate(0)));

    // WHEN
    const now = last(run(space, { kind: "drop" }));

    // THEN
    expect(Object.keys(now.owners).map(Number)).toEqual([0, 32]);
  });

  it("gives a page that was free, in the file, to the segment that requests it", () => {
    return everyOperation(({ before, operation, now }) => {
      // GIVEN
      if (operation.kind !== "allocate") return;

      // WHEN
      const got = newPages(before, now);

      // THEN
      expect(got.length).toBeLessThanOrEqual(1);
      for (const page of got) {
        expect(now.owners[page]).toBe(operation.segment);
        expect(page).toBeLessThan(now.size);
        expect(page).toBeLessThan(now.limit);
      }
    });
  });

  it("gives a page whenever the disk has room for the reservation", () => {
    return everyOperation(({ before, operation, frames, now }) => {
      // GIVEN
      if (operation.kind !== "allocate") return;

      // WHEN
      const isGiven = newPages(before, now).length === 1;

      // THEN a request without a page ends with an error, which a file that can grow twice its width never has
      expect(frames.at(-1)?.result?.includes("エラー")).toBe(!isGiven);
      if (!before.isDiskFull && before.size < (DISK_EXTENTS - 4) * EXTENT) expect(isGiven).toBe(true);
    });
  });

  it("changes no page of the other segment", () => {
    return everyOperation(({ before, operation, now }) => {
      // GIVEN
      const changed =
        operation.kind === "allocate"
          ? operation.segment
          : operation.kind === "free"
            ? before.owners[operation.page]
            : undefined;

      // WHEN
      const others = NAMES.filter((name) => name !== changed);

      // THEN
      for (const name of others) {
        expect(pagesOfOwner(now, name)).toEqual(pagesOfOwner(before, name));
        expect(now.segments[name]).toEqual(before.segments[name]);
      }
    });
  });

  it("keeps each extent before the limit in the one list that its used pages call for", () => {
    return everyOperation(({ now }) => {
      // GIVEN
      const inLists = [...Object.values(now.lists), ...NAMES.map((name) => ownedBy(now, name))].flat();

      // WHEN
      const extents = Array.from({ length: now.limit / EXTENT }, (_, extent) => extent);

      // THEN
      expect(inLists.toSorted((one, other) => one - other)).toEqual(extents);
      for (const extent of extents) {
        const used = usedIn(now, extent);
        const place = placeOfExtent(now, extent)!;
        const isOwned = "segment" in place;
        const least = hasDescriptorPage(extent) ? 1 : 0;
        if (used === EXTENT) expect(place.list).toBe(isOwned ? "full" : "fullFrag");
        else if (used === 0) expect(place).toEqual({ list: "free" });
        else expect(place.list).toBe(isOwned ? "notFull" : "freeFrag");
        // An extent that a segment owns has a page of the segment, since the last one to be freed gives it back
        if (isOwned) expect(used).toBeGreaterThan(least);
      }
    });
  });

  it("initializes the descriptors of the extents from the limit on as free and of no segment, and shows the values", () => {
    return everyOperation(({ before, frames }) => {
      frames.forEach((frame, at) => {
        if (!rulesOf([frame]).includes("fill")) return;

        // GIVEN the limit that the fill starts from
        const from = (frames[at - 1]?.space ?? before).limit / EXTENT;

        // WHEN
        const extents = Array.from({ length: frame.space.limit / EXTENT - from }, (_, more) => from + more);

        // THEN
        expect(rulesOf([frame]).includes("descriptor-init")).toBe(extents.length > 0);
        expect(rulesOf([frame]).includes("no-page-number")).toBe(extents.length > 0);
        expect(frame.focus?.extents).toEqual(extents);
        for (const extent of extents) {
          const isDescribed = hasDescriptorPage(extent);
          expect(pagesOf(extent).filter((page) => frame.space.owners[page] !== undefined)).toEqual(
            isDescribed ? [extent * EXTENT] : [],
          );
          expect(placeOfExtent(frame.space, extent)).toEqual({ list: isDescribed ? "freeFrag" : "free" });
          expect(frame.note).toContain(`extent ${extents.join("、")} の extent 記述子を初期化する。`);
        }
      });
    });
  });

  it("has the pages of a segment in its array of frag pages or in the extents that it owns", () => {
    return everyOperation(({ now }) => {
      for (const name of NAMES) {
        // GIVEN
        const segment = now.segments[name]!;

        // WHEN
        const inFrags = pagesOfOwner(now, name).filter((page) => ownerOfExtent(now, extentOf(page)) !== name);

        // THEN
        expect(fragsOf(segment).toSorted((one, other) => one - other)).toEqual(inFrags);
      }
    });
  });

  it("counts as used the pages given and not freed, and the descriptor pages of the extents that it borrows", () => {
    // GIVEN
    const counts = (list: readonly Played[], name: SegmentName): number =>
      list.reduce((sum, { before, operation, now }) => {
        if (operation.kind === "free") return sum - (before.owners[operation.page] === name ? 1 : 0);
        return sum + newPages(before, now).filter((page) => now.owners[page] === name).length;
      }, 0);
    return fc.assert(
      fc.property(steps, (list) => {
        // WHEN
        const played = play(list);
        const now = played.at(-1)?.now ?? startSpace();

        // THEN the branch segment starts with the root page
        for (const name of NAMES) {
          const lent = ownedBy(now, name).filter(hasDescriptorPage).length;
          const first = name === "branch" ? 1 : 0;
          expect(usedPages(now, now.segments[name]!)).toBe(first + counts(played, name) + lent);
        }
      }),
      { numRuns: 1000 },
    );
  });

  it("makes no segment own another extent before it uses as many pages as the limit of frag pages", () => {
    return everyOperation(({ before, now }) => {
      for (const name of NAMES) {
        // GIVEN
        const isGrown = ownedBy(now, name).length > ownedBy(before, name).length;

        // WHEN
        const used = usedPages(before, before.segments[name]!);

        // THEN
        if (isGrown) expect(used).toBeGreaterThanOrEqual(FRAG_LIMIT);
      }
    });
  });

  it("owns no other extent without a direction while one that it owns has a free page, unless the hint is in a FREE one", () => {
    return everyOperation(({ before, operation, now }) => {
      // GIVEN
      if (operation.kind !== "allocate" || operation.direction !== "none") return;
      const { segment: name, hint } = operation;
      if (before.lists.free.includes(extentOf(hint))) return;

      // WHEN
      const hasFree = ownedBy(before, name).some((extent) => usedIn(before, extent) < EXTENT);

      // THEN
      if (hasFree) expect(ownedBy(now, name)).toHaveLength(ownedBy(before, name).length);
    });
  });

  it("reserves no more than the free extents, and leaves the extents that a normal operation has to leave", () => {
    return everyOperation(({ before, operation, now }) => {
      // GIVEN a file from which the extents are counted
      if (operation.kind !== "reserve" || before.size < EXTENT || now.reserved === undefined) return;

      // WHEN
      const free = countFree(now);

      // THEN
      expect(now.reserved).toBe(operation.extents);
      expect(now.reserved).toBeLessThanOrEqual(free);
      if (operation.as === "normal") expect(free).toBeGreaterThan(countKept(now.size, "normal") + operation.extents);
    });
  });

  it("reserves 2 extents as a normal operation for a request that nobody reserved for", () => {
    return everyOperation(({ before, operation, frames, now }) => {
      // GIVEN a file from which the extents are counted
      if (operation.kind !== "allocate" || before.size < EXTENT || before.reserved !== undefined) return;

      // WHEN
      const held = frames.map(({ space }) => space.reserved ?? 0);
      const isShort = countFree(before) <= countKept(before.size, "normal") + 2;

      // THEN
      if (newPages(before, now).length > 0) expect(Math.max(...held)).toBe(2);
      if (before.isDiskFull && isShort) expect(newPages(before, now)).toEqual([]);
    });
  });

  it("gives the page that the rules choose, and shows the case that they choose it by", () => {
    return everyOperation(({ before, operation, frames, now }) => {
      // GIVEN
      if (operation.kind !== "allocate") return;
      const tried = frames.filter(({ rules: refs = [] }) => refs.some(({ rule }) => rule === "allocate-page"));
      if (tried.length === 0) return;
      const hint = knownHint(tried[0].space, operation.hint);

      // WHEN
      const expected = tried.map(({ space }, at) => expectedPage(space, { ...operation, hint }, at > 0));

      // THEN
      expect(tried.map((frame) => partOf([frame], "allocate-page"))).toEqual(expected.map(({ part }) => part));
      const [got] = newPages(before, now);
      if (got === undefined) return;
      expect(got).toBe(expected.at(-1)?.page);
      expect(partOf(frames, "frag-page-choice")).toBe(expected.at(-1)?.fragPart);
    });
  });

  it("shows the row of the page that it frees", () => {
    return everyOperation(({ before, operation, frames }) => {
      // GIVEN
      if (operation.kind !== "free") return;

      // WHEN
      const row = partOf(frames, "free-return-extent");

      // THEN
      expect(row).toBe(expectedRow(before, operation.page));
    });
  });

  it("gives back what a request reserved by itself, and keeps what the reader reserved", () => {
    return everyOperation(({ before, operation, now }) => {
      // GIVEN
      if (operation.kind !== "allocate" && operation.kind !== "free") return;

      // WHEN
      const { reserved } = now;

      // THEN
      expect(reserved).toBe(before.reserved);
    });
  });

  it("neither makes the file smaller nor moves the limit back", () => {
    return everyOperation(({ before, now }) => {
      // GIVEN
      const { size, limit } = before;

      // WHEN
      const grown = [now.size >= size, now.limit >= limit, now.size <= DISK_EXTENTS * EXTENT];

      // THEN
      expect(grown).toEqual([true, true, true]);
      if (before.isDiskFull) expect(now.size).toBe(size);
    });
  });

  it("leaves only the descriptor pages used when the B+Tree is dropped", () => {
    return fc.assert(
      fc.property(steps, (list) => {
        // GIVEN
        const space = { ...(play(list).at(-1)?.now ?? startSpace()), reserved: undefined };

        // WHEN
        const frames = run(space, { kind: "drop" });
        const { owners, lists, segments, limit } = last(frames);

        // THEN
        expect(Object.keys(owners).every((page) => Number(page) % EXTENT === 0)).toBe(true);
        expect(Object.values(owners).every((owner) => owner === "management")).toBe(true);
        expect([segments.leaf, segments.branch]).toEqual([undefined, undefined]);
        expect(lists.free.length + lists.freeFrag.length).toBe(limit / EXTENT);
        // One extent or one frag page in a frame. The last frag page takes the inode with it, and without a frag page
        // the inode takes a frame of its own. Each segment has one frame more, for the look at its segment header
        const counts = NAMES.map(
          (name) => 1 + ownedBy(space, name).length + Math.max(fragsOf(space.segments[name]!).length, 1),
        );
        expect(frames).toHaveLength(counts[0] + counts[1]);
        // The segment of the branch nodes is left as it is until the one of the leaf nodes is freed
        const withLeaf = frames.filter((frame) => frame.space.segments.leaf !== undefined);
        for (const frame of withLeaf) expect(frame.space.segments.branch).toEqual(space.segments.branch);
      }),
      { numRuns: 1000 },
    );
  });

  it("looks at the root page, which has both segment headers, before it frees each segment", () => {
    return everySpace((space) => {
      // GIVEN
      const frames = run(space, { kind: "drop" });

      // WHEN
      const looks = frames.filter((frame) => rulesOf([frame]).includes("free-segment-header-free"));

      // THEN
      expect(looks.map(({ focus }) => [focus?.segment, focus?.pages])).toEqual([
        ["leaf", [2]],
        ["branch", [2]],
      ]);
      expect(looks.map((frame) => frame.space.owners[2])).toEqual(["branch", "branch"]);
      const leafEnd = frames.findIndex((frame) => frame.space.segments.leaf === undefined);
      expect(looks.map((frame) => frames.indexOf(frame))).toEqual([0, leafEnd + 1]);
      expect(rulesOf(frames)).not.toContain("free-segment-done");
      expect(unknownIn(frames)).toEqual([]);
    });
  });

  it("stops a drop once the segment of the leaf nodes is freed, and leaves the segment of the branch nodes", () => {
    return everySpace((space) => {
      // GIVEN
      const whole = run(space, { kind: "drop" });

      // WHEN
      const frames = run(space, { kind: "drop", stop: "leaf" });
      const now = last(frames);

      // THEN
      expect([now.segments.leaf, now.segments.branch]).toEqual([undefined, space.segments.branch]);
      expect([pagesOfOwner(now, "leaf"), pagesOfOwner(now, "branch")]).toEqual([[], pagesOfOwner(space, "branch")]);
      // The inode page stays, because the inode of the branch nodes is in use
      expect(now.owners[1]).toBe("management");
      const count = 1 + ownedBy(space, "leaf").length + Math.max(fragsOf(space.segments.leaf!).length, 1);
      expect(frames.map((frame) => frame.space)).toEqual(whole.slice(0, count).map((frame) => frame.space));
      expect(unknownIn(frames)).toEqual([]);
    });
  });

  it("takes a segment whose inode is unused as freed when a stopped drop runs again, and frees the other", () => {
    return everySpace((space) => {
      // GIVEN
      const half = last(run(space, { kind: "drop", stop: "leaf" }));

      // WHEN
      const frames = run(half, { kind: "drop" });

      // THEN
      expect(frames.slice(0, 3).map((frame) => [frame.focus?.segment, ...rulesOf([frame])])).toEqual([
        ["leaf", "free-segment-header-free"],
        ["leaf", "free-segment-done"],
        ["branch", "free-segment-header-free"],
      ]);
      expect(frames.slice(0, 3).map((frame) => frame.space)).toEqual([half, half, half]);
      expect(rulesOf(frames.slice(3))).not.toContain("free-segment-done");
      expect(frames).toHaveLength(
        3 + ownedBy(space, "branch").length + Math.max(fragsOf(space.segments.branch!).length, 1),
      );
      expect(last(frames)).toEqual(last(run(space, { kind: "drop" })));
      expect(unknownIn(frames)).toEqual([]);
    });
  });

  it("lets a stopped drop only go on to its end", () => {
    return everySpace((space) => {
      // GIVEN
      const half = last(run(space, { kind: "drop", stop: "leaf" }));

      // WHEN
      const others: Operation[] = [
        ...NAMES.map((name) => allocate(0, "none", name)),
        ...freeablePages(half).map((page): Operation => ({ kind: "free", page })),
        { kind: "reserve", as: "normal", extents: 1 },
        { kind: "reserve", as: "cleanup", extents: 1 },
        { kind: "drop", stop: "leaf" },
      ];

      // THEN
      expect(others.map((operation) => run(half, operation))).toEqual(others.map(() => []));
      expect(canRun(half, { kind: "drop" })).toBe(true);
      expect(canRun(last(run(half, { kind: "drop" })), { kind: "drop" })).toBe(false);
    });
  });

  it("shows the ratio of the reservation, which is 12.5, with the condition of the margin", () => {
    return everyOperation(({ operation, frames }) => {
      // GIVEN
      if (operation.kind !== "allocate") return;

      // WHEN
      const withMargin = frames.filter((frame) => rulesOf([frame]).includes("reserve-margin"));

      // THEN
      // Every frame that says which case applies, of which a request has none when it fails for lack of a reservation
      expect(withMargin.length).toBe(frames.filter((frame) => partOf([frame], "allocate-page") !== undefined).length);
      for (const frame of withMargin) {
        expect(rulesOf([frame])).toContain("reserve-factor");
        expect(frame.note).toContain("× 12.5 / 100");
      }
    });
  });

  it("shows only what the model has, and the result at the last step alone", () => {
    return everyOperation(({ frames }) => {
      // GIVEN
      const refs = frames.flatMap(({ rules: shown = [] }) => shown);

      // WHEN
      const unknown = refs.filter((ref) => !isInRules(rules, ref) || ruleTitle(ref.rule) === "");

      // THEN
      expect(unknown).toEqual([]);
      expect(missingEdgesIn(flows, frames)).toEqual([]);
      expect(frames.map(({ result }) => result !== undefined)).toEqual(frames.map((_, at) => at === frames.length - 1));
    });
  });

  it("runs every example", () => {
    // GIVEN
    const list = examples;

    // WHEN
    const counts = list.map(({ space, operation }) => run(space, operation).length);

    // THEN
    expect(counts.every((count) => count > 0)).toBe(true);
    expect(new Set(list.map(({ title }) => title)).size).toBe(list.length);
  });

  it("does nothing for an operation that cannot run", () => {
    // GIVEN
    const space = startSpace();

    // WHEN
    const frames = [
      run(space, { kind: "free", page: 2 }),
      run(space, { kind: "release" }),
      run(last(run(space, { kind: "drop" })), allocate(0)),
    ];

    // THEN
    expect(frames).toEqual([[], [], []]);
  });
});
