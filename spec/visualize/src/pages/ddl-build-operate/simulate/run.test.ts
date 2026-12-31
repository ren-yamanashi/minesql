import * as fc from "fast-check";
import { describe, expect, it } from "vite-plus/test";
import { flows, rules } from "../../ddl-log-operate/model-text";
import { isInRules, missingEdgesIn } from "../../operate/testing/model-checks";
import { examples } from "../examples";
import { ruleTitle } from "../rule-title";
import { type Memory, ROWS } from "../scale";
import {
  DEFAULT_SETTINGS,
  type Entry,
  type Kind,
  orderText,
  pagesAt,
  resultOf,
  type Server,
  startServer,
} from "../server";
import { builds, everyOperation, play } from "../testing/play";
import { after, type Operation, operationText, run, runAll } from "./run";
import type { Frame } from "./trace";

const step: Operation = { kind: "step" };
const stage: Operation = { kind: "stage" };
const times = (count: number, one: Operation): Operation[] => Array.from({ length: count }, () => one);

/** The rules of each step, in the order in which the step shows them. */
const rulesOf = (frames: readonly Frame[]): string[] =>
  frames.map(({ rules: shown = [] }) =>
    shown.map(({ rule, part }) => (part === undefined ? rule : `${rule}/${part}`)).join(" "),
  );

/** The steps of the flow, with one for the frames in a row of the same step. */
const passedOf = (frames: readonly Frame[]): Pick<Frame, "path">[] => {
  const steps = frames.flatMap(({ path }) => path);
  return [{ path: steps.filter(({ step: one }, at) => one !== steps[at - 1]?.step) }];
};

const numberIn =
  (kind: Kind) =>
  ({ key, value }: Entry): number =>
    kind === "same order" ? key : value;

/** The pages of each level from the leaves, each as the numbers of its records. The copied root is a level too. */
const levelsOf = ({ kind, pages, root }: Server): (number | "min")[][][] => {
  const all = root.records.length === 0 ? pages : [...pages, root];
  const count = Math.max(-1, ...all.map(({ level }) => level)) + 1;
  return Array.from({ length: count }, (_, level) =>
    all
      .filter((page) => page.level === level)
      .map(({ records }) => records.map(({ entry }) => (entry === "min" ? entry : numberIn(kind)(entry)))),
  );
};
const countsOf = (server: Server): number[][] => levelsOf(server).map((pages) => pages.map(({ length }) => length));

const SCENES = [
  "keep-scan-order",
  "build-config",
  "build-threads",
  "build-threads/exceptions.1",
  "build-defaults/rows.1",
  "build-share",
  "build-io-buffer/rows.1",
  "build-io-buffer/rows.4",
  "build-io-buffer/rows.5",
  "build-memory/cases.1",
  "build-memory/cases.2",
  "build-memory/otherwise",
  "write-sorted-run",
  "build-file-directory",
  "merge-runs",
  "add-node-pointer/rows.1",
  "add-node-pointer/rows.2",
  "copy-to-root",
  "bulk-load-no-redo",
  "bulk-load-no-redo/exceptions.1",
  "fill-factor",
  "reserved-space",
  "reserved-space/notes.1",
  "next-page/cases.1",
  "next-page/cases.2",
  "next-page/cases.3",
  "next-page/otherwise",
];

// The tests with random operations can take longer than the default of 5 seconds on a slow machine
describe("run", { timeout: 60_000 }, () => {
  it("reaches every rule in the builds of one run of a property", async () => {
    // GIVEN the same builds every time
    const drawn = await fc.sample(builds, { numRuns: 1000, seed: 1 });

    // WHEN
    const passed = new Set<string>();
    for (const build of drawn) {
      play(build, ({ frames }) => {
        for (const shown of rulesOf(frames)) for (const rule of shown.split(" ")) passed.add(rule);
      });
    }

    // THEN
    expect(SCENES.filter((scene) => !passed.has(scene))).toEqual([]);
  });

  it("goes through the scan, the merge and the bulk load as often as the rows call for", () => {
    return everyOperation(({ now, expected }) => {
      // THEN
      expect(now.next).toBe(expected.next);
      expect(now.threads).toHaveLength(expected.threads);
    });
  });

  it("fills the memory of each thread up to its share of the memory of the build, or with the rows that are left", () => {
    return everyOperation(({ before, frames, expected }) => {
      let { threads } = before;
      for (const { server, rules: shown = [], note } of frames) {
        // GIVEN
        const isScan = server.threads.some(({ read }, at) => read > threads[at].read);
        const left = threads.map(({ range, read }) => range.length - read);
        ({ threads } = server);

        // WHEN
        const held = threads.map(({ memory }) => memory.length);

        // THEN
        const parts = shown.filter(({ rule }) => rule === "build-memory").map(({ part }) => part);
        expect(parts).toEqual(isScan ? [expected.memoryRow] : []);
        if (!isScan) continue;
        expect(held).toEqual(left.map((count) => Math.min(count, expected.memory)));
        if (server.kind !== "same order") expect(note?.includes("いっぱい")).toBe(held[0] === expected.memory);
      }
    });
  });

  it("shows at the start how the memory of the build is divided, and the buffer for the share", () => {
    return everyOperation(({ before, frames, expected }) => {
      // GIVEN
      if (before.next !== "start") return;

      // THEN
      expect(frames[0].rules?.slice(-2)).toEqual([
        { rule: "build-share" },
        { rule: "build-io-buffer", part: expected.buffer.row },
      ]);
    });
  });

  // The setting is divided among the threads of the scan, of which a rebuild that keeps the order has one
  it.each<[Kind, 1 | 2, Memory, number[][]]>([
    ["secondary", 1, 24, [[4, 4, 4]]],
    ["secondary", 1, 32, [[6, 6]]],
    ["secondary", 1, 40, [[9, 3]]],
    ["secondary", 1, 48, [[12]]],
    ["secondary", 1, 1024, [[12]]],
    [
      "secondary",
      2,
      24,
      [
        [5, 1],
        [5, 1],
      ],
    ],
    [
      "new order",
      2,
      32,
      [
        [5, 1],
        [5, 1],
      ],
    ],
    ["secondary", 2, 40, [[6], [6]]],
    [
      "secondary",
      2,
      48,
      [
        [4, 2],
        [4, 2],
      ],
    ],
  ])("writes for a %s with %i threads and the memory of %i KiB the runs %j", (kind, threads, memory, sizes) => {
    // WHEN
    const server = after(startServer(kind, { ...DEFAULT_SETTINGS, threads, memory }), times(2, stage));

    // THEN
    expect(server.threads.map(({ runs }) => runs.map(({ length }) => length))).toEqual(sizes);
  });

  it("says that a run without another to merge with stays as it is", () => {
    // GIVEN
    const scanned = ([24, 32] as const).map((memory) =>
      after(startServer("secondary", { ...DEFAULT_SETTINGS, threads: 1, memory }), times(2, stage)),
    );

    // WHEN
    const notes = scanned.map((server) => run(server, step)[0].note?.includes("相手の無い並び"));

    // THEN
    expect(notes).toEqual([true, false]);
  });

  it("says that nothing is merged when the memory of each thread has held all its entries, and only then", () => {
    return everyOperation(({ before, frames }) => {
      // GIVEN
      if (before.next !== "merge") return;

      // THEN
      const isSingle = before.threads.every(({ runs }) => runs.length === 1);
      expect(frames[0].text?.includes("マージせずに済む")).toBe(isSingle);
      if (isSingle) expect(frames.at(-1)?.server).toEqual({ ...before, next: "load" });
    });
  });

  it("writes the sorted memory of each thread to its file, and merges the runs two at a time", () => {
    return everyOperation(({ now, expected }) => {
      // GIVEN
      if (now.kind === "same order") {
        // THEN
        expect(now.threads.flatMap(({ runs }) => runs)).toEqual([]);
        return;
      }
      if (now.pages.length > 0 || now.root.records.length > 0) return;

      // WHEN
      const runs = now.threads.map((thread) => thread.runs.map((one) => one.map(numberIn(now.kind))));

      // THEN
      expect(runs).toEqual(expected.runs);
    });
  });

  it("keeps every entry that a thread has read in one place: its memory, its file or the leaves", () => {
    return everyOperation(({ frames }) => {
      for (const { server } of frames.filter(({ judged }) => judged === undefined)) {
        // GIVEN a step that has no entry in hand
        const { threads, pages, root } = server;
        if (pages.some(({ records }) => records.length === 0)) continue;

        // WHEN
        const isCopied = pages.some(({ level, records }) => level === root.level && records === root.records);
        const leaves = [...pages, ...(isCopied ? [] : [root])].filter(({ level }) => level === 0);
        const inLeaves = leaves.flatMap(({ records }) => records.map(({ entry }) => entry));
        const waiting = threads.flatMap(({ memory, runs }) => [...memory, ...runs.flat()]);
        const read = threads.flatMap((thread) => thread.range.slice(0, thread.read));

        // THEN
        const keys = [...inLeaves, ...waiting].map((entry) => (entry === "min" ? 0 : entry.key));
        expect(keys.toSorted((one, other) => one - other)).toEqual(read.map(({ key }) => key));
      }
    });
  });

  it("fills the pages of every level as the rules call for", () => {
    return everyOperation(({ now, expected }) => {
      // THEN
      expect(levelsOf(now)).toEqual(expected.levels);
    });
  });

  it("decides every insert by the row of the rule for the records on the page", () => {
    return everyOperation(({ frames, expected }) => {
      for (const { server, judged, level = 0, rules: shown = [] } of frames) {
        if (judged === undefined) continue;
        const page = server.pages.find(({ no }) => no === judged.page);
        const isInserted = judged.row === "cases.2" || judged.row === "otherwise";

        // WHEN
        const row = expected.rowFor((page?.records.length ?? 0) - (isInserted ? 1 : 0), level);

        // THEN
        expect(judged).toMatchObject({ row, size: expected.sizeAt(level), reserved: expected.reserved });
        expect(shown.filter(({ rule }) => rule !== "add-node-pointer")).toEqual([{ rule: "next-page", part: row }]);
        if (isInserted) expect(page?.free).toBe(judged.free - judged.size - judged.slots);
      }
    });
  });

  it("puts a node pointer to a page that another follows, and to the last page of a level at the end", () => {
    return everyOperation(({ before, frames }) => {
      for (const { server, judged, rules: shown = [] } of frames) {
        // GIVEN
        const child = server.pages.find(({ no }) => no === judged?.page)?.records.at(-1)?.child;
        const isInserted = judged?.row === "cases.2" || judged?.row === "otherwise";
        const isPointer = isInserted && child !== undefined;

        // WHEN
        const parts = shown.filter(({ rule }) => rule === "add-node-pointer").map(({ part }) => part);

        // THEN
        const level = server.pages.find(({ no }) => no === child)?.level;
        const isLast = server.pages.filter((page) => page.level === level).at(-1)?.no === child;
        expect(parts).toEqual(isPointer ? [isLast ? "rows.2" : "rows.1"] : []);
        if (isPointer && isLast) expect(before.threads.flatMap(({ runs }) => runs.flat())).toEqual([]);
      }
    });
  });

  it("points from each level to the pages of the level below, in their order", () => {
    return everyOperation(({ now }) => {
      const all = now.root.records.length === 0 ? now.pages : [...now.pages, now.root];
      for (const { level } of all.filter((page) => page.level > 0)) {
        // WHEN
        const children = all
          .filter((page) => page.level === level)
          .flatMap(({ records }) => records.map(({ child }) => child));

        // THEN
        const below = all.filter((page) => page.level === level - 1).map(({ no }) => no);
        expect(children).toEqual(now.root.records.length === 0 ? below.slice(0, -1) : below);
      }
    });
  });

  it("copies the page of the top level to the root, and frees the copied page only after that", () => {
    return everyOperation(({ before, frames }) => {
      // GIVEN
      if (before.next !== "finish") return;

      // WHEN
      const [copied, freed] = frames.slice(-2);
      const { pages, root } = copied.server;
      const top = pages.filter(({ level }) => level === Math.max(...pages.map((page) => page.level)));

      // THEN
      expect(frames.slice(0, -2).flatMap(({ server }) => server.root.records)).toEqual([]);
      expect(top).toHaveLength(1);
      expect(top[0].records.length).toBeGreaterThan(0);
      expect(root).toMatchObject({ level: top[0].level, records: top[0].records });
      expect(freed.server.pages).toEqual(pages.filter((page) => page !== top[0]));
      expect(freed.server.root).toEqual(root);
      expect(copied.text).toBe(`最も上のレベルのページ ${top[0].no} を、ルートのページ ${root.no} にコピーする`);
      expect(freed.text).toBe(`コピーの元のページ ${top[0].no} を解放する`);
    });
  });

  it("writes to the redo log the allocation of each page, and the mark at the end", () => {
    return everyOperation(({ now, expected }) => {
      // GIVEN
      const numbers = now.pages.map(({ no }) => no);
      const allocated = now.redo.flatMap((log) => (log.kind === "page" ? [log.no] : []));

      // THEN
      expect(allocated).toHaveLength(expected.levels.flat().length);
      expect(new Set([now.root.no, ...allocated]).size).toBe(allocated.length + 1);
      expect(allocated).toEqual(expect.arrayContaining(numbers));
      expect(now.redo.filter(({ kind }) => kind === "load mark")).toHaveLength(expected.isFlushed ? 1 : 0);
      expect(now.redo.at(-1)?.kind === "load mark").toBe(expected.isFlushed);
    });
  });

  it("puts a page in the flush list once it has ended, and writes all the pages at the end", () => {
    return everyOperation(({ now, expected }) => {
      // GIVEN
      const all = expected.isFinished ? [now.root, ...now.pages] : now.pages;
      const lastLeaf = now.pages.filter(({ level }) => level === 0).at(-1);

      // THEN
      for (const page of all) {
        const isFilling = !expected.isFinished && page === lastLeaf;
        expect(page.state).toBe(expected.isFlushed ? "written" : isFilling ? "filling" : "in flush list");
      }
      if (!expected.isFinished) expect(now.root.records).toEqual([]);
    });
  });

  it("shows only what the model has, and the result at the last step alone", () => {
    return everyOperation(({ frames }) => {
      // WHEN
      const shown = frames.flatMap(({ rules: own = [] }) => own);

      // THEN
      expect(missingEdgesIn(flows, passedOf(frames))).toEqual([]);
      expect(shown.filter((ref) => !isInRules(rules, ref))).toEqual([]);
      expect(shown.map(({ rule }) => ruleTitle(rule))).not.toContain("");
      expect(frames.map(({ result }) => result !== undefined)).toEqual(frames.map((_, at) => at === frames.length - 1));
      // A step shows the figure of a rule once
      for (const { rules: own = [] } of frames) expect(new Set(own.map(({ rule }) => rule)).size).toBe(own.length);
    });
  });

  it.each<[Kind, string[]]>([
    [
      "secondary",
      ["is-order-kept:no", "scan", "sort", "bulk-load", "flush-pages", "is-mark-skipped:no", "write-load-mark"],
    ],
    ["same order", ["is-order-kept:yes", "load-in-scan-order", "flush-pages", "is-mark-skipped:no", "write-load-mark"]],
    [
      "new order",
      ["is-order-kept:no", "scan", "sort", "bulk-load", "flush-pages", "is-mark-skipped:no", "write-load-mark"],
    ],
  ])("passes the steps of the flow for the kind %s", (kind, expected) => {
    // WHEN
    const frames = runAll(startServer(kind), times(6, stage));

    // THEN
    const [{ path }] = passedOf(frames);
    expect(path.map(({ step: one, answer }) => (answer === undefined ? one : `${one}:${answer}`))).toEqual(expected);
    expect(missingEdgesIn(flows, passedOf(frames))).toEqual([]);
  });

  // The numbers are those of the rules `next-page` and `reserved-space`, calculated apart from the simulation
  it.each<[Kind, number, number[][]]>([
    ["secondary", 100, [[5, 5, 2], [3]]],
    ["same order", 100, [[4, 4, 4], [3]]],
    ["new order", 100, [[4, 4, 4], [3]]],
    ["secondary", 80, [[4, 4, 4], [3]]],
    ["secondary", 50, [[2, 2, 2, 2, 2, 2], [2, 2, 2], [2, 1], [2]]],
    ["same order", 50, [[2, 2, 2, 2, 2, 2], [6]]],
    ["secondary", 10, [[2, 2, 2, 2, 2, 2], [2, 2, 2], [2, 1], [2]]],
  ])("makes of a %s with the fill factor %i the pages %j", (kind, fill, counts) => {
    // WHEN
    const server = after(startServer(kind, { ...DEFAULT_SETTINGS, fill }), times(6, stage));

    // THEN
    expect(countsOf(server)).toEqual(counts);
    expect(resultOf(server)?.levels).toEqual(counts.map(({ length }) => length));
  });

  it("makes the only page the root when the leaves have one page", () => {
    // WHEN
    const server = after(startServer("secondary", { ...DEFAULT_SETTINGS, size: 500 }), times(6, stage));

    // THEN
    expect(countsOf(server)).toEqual([[ROWS.length]]);
    expect(server.pages).toEqual([]);
    expect(server.root.level).toBe(0);
  });

  it("has no result to compare before the root has its records", () => {
    // WHEN
    const [loaded, finished] = [4, 5].map((count) => after(startServer(), times(count, stage)));

    // THEN
    expect(resultOf(loaded)).toBeUndefined();
    expect(resultOf(finished)).toEqual({ kind: "secondary", settings: DEFAULT_SETTINGS, levels: [3, 1] });
  });

  it("does nothing once the build is over", () => {
    // GIVEN
    const server = after(startServer(), times(6, stage));

    // WHEN
    const frames = [run(server, step), run(server, stage)];

    // THEN
    expect(server.next).toBe("done");
    expect(frames).toEqual([[], []]);
    expect(after(server, [step])).toBe(server);
  });

  it("leaves the result of the last operation alone when several are run as one", () => {
    // WHEN
    const frames = runAll(startServer(), times(2, step));

    // THEN
    expect(frames.map(({ result }) => result)).toEqual([undefined, undefined, "メモリが空き、続きを走査できる"]);
  });

  it("names a step and a stage apart", () => {
    // GIVEN
    const scanning = after(startServer(), [step]);

    // WHEN
    const texts = [step, stage].map((one) => operationText(scanning, one));

    // THEN
    expect(texts).toEqual(["メモリに入る分を走査する", "すべての行を走査する"]);
  });

  it.each<[Kind, string]>([
    ["secondary", "(12, 20) を、ページ 5 に入れる"],
    ["same order", "id 10、c 48 の行を、ページ 5 に入れる"],
    ["new order", "id 20、c 12 の行を、ページ 5 に入れる"],
  ])("names the entry of a %s by what the index holds", (kind, expected) => {
    // WHEN
    const frames = runAll(startServer(kind), times(4, stage));

    // THEN
    expect(frames.find(({ judged }) => judged !== undefined)?.text).toBe(expected);
  });

  it.each<[Kind, string]>([
    ["secondary", "12"],
    ["same order", "20"],
    ["new order", "12"],
  ])("shows an entry of a %s by the value that orders it", (kind, expected) => {
    // WHEN
    const text = orderText(kind, { key: 20, value: 12 });

    // THEN
    expect(text).toBe(expected);
  });

  describe("examples", () => {
    const of = (title: string): Frame[] => {
      const example = examples.find((one) => one.title === title);
      if (example === undefined) throw new Error(`no example ${title}`);
      return runAll(example.server, example.operations);
    };
    const lastOf = (frames: readonly Frame[]): Server => frames.at(-1)?.server ?? startServer();
    /** The rules of the steps that put the entries, with the count of the steps in a row that show the same. */
    const groupsOf = (list: readonly string[]): [string, number][] => {
      const groups: [string, number][] = [];
      for (const one of list) {
        const last = groups.at(-1);
        if (last?.[0] === one) last[1] += 1;
        else groups.push([one, 1]);
      }
      return groups;
    };

    const ALLOCATED = "bulk-load-no-redo/exceptions.1";
    const FIRST = `${ALLOCATED} fill-factor reserved-space`;
    const FIRST_FULL = `${FIRST}/notes.1`;
    const [FULL, FEW, KEPT, FITS] = ["cases.1", "cases.2", "cases.3", "otherwise"].map((row) => `next-page/${row}`);
    const [ENDED, LAST] = ["add-node-pointer/rows.1", "add-node-pointer/rows.2"];
    const COPIED = "copy-to-root bulk-load-no-redo";

    it("runs every operation of every example", () => {
      for (const { server, operations } of examples)
        operations.reduce((now, operation) => {
          // THEN
          expect(run(now, operation)).not.toEqual([]);
          return after(now, [operation]);
        }, server);
    });

    it("scans with two threads, and merges the runs of each", () => {
      // WHEN
      const frames = of("2 つのスレッドで走査し、マージしてから入れる");

      // THEN
      const started = "build-config build-threads build-share build-io-buffer/rows.1";
      const scanned = [
        "build-threads build-memory/cases.2 build-defaults/rows.1",
        "write-sorted-run build-file-directory",
      ];
      expect(rulesOf(frames).slice(0, 6)).toEqual([started, ...scanned, ...scanned, "merge-runs"]);
      expect(frames.slice(2, 6).map(({ server }) => server.threads.map(({ runs }) => runs.length))).toEqual([
        [1, 1],
        [1, 1],
        [2, 2],
        [1, 1],
      ]);
      expect(rulesOf(frames).slice(-4)).toEqual([COPIED, "copy-to-root", "bulk-load-no-redo", ""]);
      expect(levelsOf(lastOf(frames))[0].flat()).toEqual([12, 16, 24, 28, 36, 48, 52, 60, 68, 72, 84, 96]);
      expect(lastOf(frames).next).toBe("done");
    });

    it("moves on from a page of a secondary index when the record does not fit", () => {
      // WHEN
      const frames = of("割合 100 のセカンダリインデックス");

      // THEN
      expect(groupsOf(rulesOf(frames))).toEqual([
        [FIRST, 1],
        [FEW, 2],
        [FITS, 3],
        [FULL, 1],
        [ALLOCATED, 1],
        [FIRST, 1],
        [`${ENDED} ${FEW}`, 1],
        [FEW, 2],
        [FITS, 3],
        [FULL, 1],
        [ALLOCATED, 1],
        [`${ENDED} ${FEW}`, 1],
        [FEW, 2],
        [`${LAST} ${FITS}`, 1],
        [COPIED, 1],
        ["copy-to-root", 1],
      ]);
      const [full] = frames.filter(({ judged }) => judged?.row === "cases.1");
      expect(full.judged).toEqual({ page: 5, size: 3060, slots: 0, free: 949, reserved: 0, row: "cases.1" });
    });

    it("keeps the space free in a clustered index, and takes the rows in the order of the scan", () => {
      // WHEN
      const frames = of("割合 100 で、主キーの順が変わらない作り直し");

      // THEN
      const SCANNED = "keep-scan-order build-threads/exceptions.1 build-memory/otherwise";
      expect(groupsOf(rulesOf(frames))).toEqual([
        ["build-config keep-scan-order build-share build-io-buffer/rows.1", 1],
        [SCANNED, 1],
        [FIRST_FULL, 1],
        [FEW, 2],
        [FITS, 2],
        [KEPT, 1],
        [ALLOCATED, 1],
        [FIRST_FULL, 1],
        [`${ENDED} ${FEW}`, 1],
        [FEW, 2],
        [SCANNED, 1],
        [FITS, 2],
        [KEPT, 1],
        [ALLOCATED, 1],
        [`${ENDED} ${FEW}`, 1],
        [FEW, 2],
        [FITS, 2],
        [`${LAST} ${FITS}`, 1],
        [COPIED, 1],
        ["copy-to-root", 1],
        ["bulk-load-no-redo", 1],
        ["", 1],
      ]);
      expect(frames.find(({ judged }) => judged?.row === "cases.3")?.judged?.reserved).toBe(1024);
      expect(lastOf(frames).root.records.map(({ entry }) => entry)).toEqual([
        "min",
        { key: 50, value: 72 },
        { key: 90, value: 96 },
      ]);
    });

    it("leaves a fifth of every leaf free with a fill factor of 80", () => {
      // WHEN
      const frames = of("割合を 80 に下げる");

      // THEN
      expect(frames.find(({ judged }) => judged?.row === "cases.3")?.judged?.reserved).toBe(3276);
      expect(countsOf(lastOf(frames))).toEqual([[4, 4, 4], [3]]);
      expect(pagesAt(lastOf(frames), 0).every(({ free }) => free >= 3276)).toBe(true);
    });

    it("makes more pages and more levels with a smaller fill factor, and compares them", () => {
      // WHEN
      const frames = of("割合を 50 に下げる");

      // THEN
      expect(lastOf(frames).previous).toMatchObject({ settings: { fill: 100 }, levels: [3, 1] });
      expect(resultOf(lastOf(frames))).toMatchObject({ settings: { fill: 50 }, levels: [6, 3, 2, 1] });
      const shown = new Set(rulesOf(frames));
      const pointers = [`${ENDED} ${FEW}`, `${LAST} ${FEW}`];
      expect(shown).toEqual(new Set([FIRST, FEW, KEPT, ALLOCATED, ...pointers, COPIED, "copy-to-root"]));
      expect(frames.find(({ judged }) => judged?.row === "cases.3")?.judged?.reserved).toBe(8192);
    });

    it("puts two records on every page however small the fill factor is", () => {
      // WHEN
      const frames = of("割合を 10 に下げる");

      // THEN
      expect(countsOf(lastOf(frames))[0]).toEqual([2, 2, 2, 2, 2, 2]);
      expect(lastOf(frames).previous).toMatchObject({ settings: { fill: 50, size: 1500 }, levels: [3, 1] });
      // The fill factor holds for the pages above the leaves too
      expect(countsOf(lastOf(frames))[1]).toEqual([2, 2, 2]);
      const pointers = [`${ENDED} ${FEW}`, `${LAST} ${FEW}`];
      const shown = new Set(rulesOf(frames));
      expect(shown).toEqual(new Set([FIRST, FEW, KEPT, ALLOCATED, ...pointers, COPIED, "copy-to-root"]));
      const [second] = frames.filter(({ judged }) => judged?.free === 14751);
      // The record leaves less than the reserved space, and still stays
      expect(second.judged).toEqual({ page: 5, size: 1500, slots: 0, free: 14751, reserved: 14745, row: "cases.2" });
    });

    it("sorts the rows of a rebuild that changes the order of the primary key", () => {
      // WHEN
      const frames = of("主キーの順が変わる作り直し");

      // THEN
      expect(frames[0].path).toEqual([{ flow: "build-index", step: "is-order-kept", answer: "no" }]);
      const merged = frames.filter(({ path }) => path.some(({ step: one }) => one === "sort"));
      expect(merged.map(({ server }) => server.threads.map(({ runs }) => runs.length))).toEqual([[2], [1]]);
      expect(rulesOf(frames)).toContain(FIRST_FULL);
      expect(rulesOf(frames)).not.toContain(FULL);
      expect(countsOf(lastOf(frames))).toEqual([[4, 4, 4], [3]]);
    });
  });
});
