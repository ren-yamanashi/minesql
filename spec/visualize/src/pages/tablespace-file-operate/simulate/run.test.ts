import * as fc from "fast-check";
import { describe, expect, it } from "vite-plus/test";
import { isInRules, missingEdgesIn } from "../../operate/testing/model-checks";
import { flows, rules } from "../../tablespace-operate/model-text";
import { ruleTitle } from "../../tablespace-operate/rule-title";
import { type Body, type DataFile, fileAt, firstServer, pathOf, type Server, SYSTEM, TABLES, UNDO } from "../disk";
import { examples } from "../examples";
import { tableGrowth, undoWidthAfter } from "./extend";
import { after, canRun, type Operation, run } from "./run";
import type { Frame } from "./trace";

type Played = { before: Server; operation: Operation; frames: Frame[]; now: Server };

/** The pages of 1 MiB, with the pages of 16 KB of the specification. */
const MIB = 64;

const table = fc.constantFrom(...TABLES);
const operations = fc.array(
  fc.oneof(
    {
      weight: 6,
      arbitrary: fc.record({ kind: fc.constant("create" as const), table, indexes: fc.constantFrom(1, 2) }),
    },
    { weight: 4, arbitrary: fc.record({ kind: fc.constant("drop" as const), table }) },
    { weight: 3, arbitrary: fc.record({ kind: fc.constant("place" as const), from: table, to: table }) },
    { weight: 2, arbitrary: table.map((name) => ({ kind: "remove" as const, path: pathOf(name) })) },
    { weight: 2, arbitrary: fc.constant({ kind: "stop" as const }) },
    { weight: 4, arbitrary: fc.constant({ kind: "start" as const }) },
    { weight: 2, arbitrary: fc.constant({ kind: "extend-system" as const }) },
    {
      weight: 6,
      arbitrary: fc.record({
        kind: fc.constant("extend-undo" as const),
        gap: fc.constantFrom("quick" as const, "slow" as const),
      }),
    },
  ),
  { maxLength: 40, size: "max" },
);

function play(list: readonly Operation[]): Played[] {
  const played: Played[] = [];
  let server = firstServer();
  for (const operation of list) {
    const frames = run(server, operation);
    const now = frames.at(-1)?.server;
    if (now === undefined) continue;
    played.push({ before: server, operation, frames, now });
    server = now;
  }
  return played;
}

/** Checks each operation of random lists of operations. */
const everyOperation = async (check: (played: Played) => void): Promise<void> =>
  await fc.assert(
    fc.property(operations, (list) => play(list).forEach(check)),
    { numRuns: 500 },
  );

const of =
  <Kind extends Operation["kind"]>(
    kind: Kind,
    check: (played: Played, operation: Extract<Operation, { kind: Kind }>) => void,
  ) =>
  (played: Played) => {
    if (played.operation.kind === kind) check(played, played.operation as Extract<Operation, { kind: Kind }>);
  };
const rulesOf = ({ rules: refs = [] }: Frame): string[] => refs.map(({ rule }) => rule);
const partOf = (frames: readonly Frame[], id: string): string | undefined =>
  frames.flatMap(({ rules: refs = [] }) => refs).find(({ rule }) => rule === id)?.part;
const pagesOf = (server: Server, path: string): number => fileAt(server.disk, path)?.pages as number;
const linked = (flow: string, step: string): string[] =>
  ((flows[flow].steps[step] as { links?: { to: string }[] }).links ?? [])
    .filter(({ to }) => to.startsWith("rules."))
    .map(({ to }) => to.slice("rules.".length));

/** The rules of the specification about a step that the model does not link to the step. */
const MORE: Record<string, string[]> = {
  "create-tablespace.create-file": ["file-per-table"],
  "create-tablespace.init-header": ["flags-by-kind", "first-page-versions"],
};
/** The rules of the operations whose frames name no step of a flow. */
const WITHOUT_FLOW: Partial<Record<Operation["kind"], string[]>> = {
  drop: ["delete-tablespace"],
  "extend-system": ["extend-system", "extend-allocate", "extend-zero-fill", "extend-size-round"],
  "extend-undo": [
    "undo-extend-width",
    "extend-undo",
    "extend-ibd",
    "extend-allocate",
    "extend-zero-fill",
    "extend-size-round",
  ],
};

describe("run", () => {
  it("names steps that follow each other in the flows, and rules and cases that the model has, with a title", async () => {
    await everyOperation(({ frames }) => {
      // GIVEN
      const refs = frames.flatMap(({ rules: shown = [] }) => shown);

      // WHEN
      const missing = missingEdgesIn(flows, frames);

      // THEN
      expect(missing).toEqual([]);
      expect(refs.filter((ref) => !isInRules(rules, ref))).toEqual([]);
      expect(refs.map(({ rule }) => ruleTitle(rule)).every((title) => title.length > 0)).toBe(true);
    });
  });

  it("shows a rule only at the steps that it is about", async () => {
    await everyOperation(({ operation, frames }) => {
      // GIVEN
      const allowed = (frame: Frame): string[] =>
        frame.path.length === 0
          ? (WITHOUT_FLOW[operation.kind] ?? [])
          : frame.path.flatMap(({ flow, step }) => [...linked(flow, step), ...(MORE[`${flow}.${step}`] ?? [])]);

      // WHEN
      const strays = frames.flatMap((frame) => rulesOf(frame).filter((id) => !allowed(frame).includes(id)));

      // THEN
      expect(strays).toEqual([]);
    });
  });

  it("shows the steps of each operation in their order, each with the rules of the step", async () => {
    const SEGMENTS = (index: number): [string, string[]][] => [
      [
        index === 0 ? "create-segments reserve-inode assign-id" : "reserve-inode assign-id",
        index === 0 ? ["inode-page-refill", "unused-inode"] : ["unused-inode"],
      ],
      ["has-header-page:no allocate-first is-allocated:yes", ["allocate-page"]],
      ["write-header", ["btree-segment-headers"]],
      ["reserve-inode assign-id", ["unused-inode"]],
      ["has-header-page:yes write-header", ["leaf-segment-no-page", "btree-segment-headers"]],
    ];
    const GROW: [string, string[]] = ["", ["extend-allocate", "extend-zero-fill", "extend-size-round"]];
    await everyOperation(({ before, operation, frames }) => {
      // GIVEN
      const ids = before.disk.files.filter(({ path }) => path !== SYSTEM).map(({ id }) => id);
      const expected = (): [string, string[]][] => {
        switch (operation.kind) {
          case "create":
            return fileAt(before.disk, pathOf(operation.table)) !== undefined
              ? [
                  ["assign-id", ["new-space-id"]],
                  ["create-file", ["file-place"]],
                ]
              : [
                  ["assign-id", ["new-space-id"]],
                  ["create-file", ["file-place", "file-per-table", "initial-file-pages"]],
                  ["init-header", ["leading-pages", "flags-by-kind", "first-page-versions"]],
                  ...Array.from({ length: operation.indexes }, (_, index) => SEGMENTS(index)).flat(),
                  ["write-root", []],
                  ["", []],
                ];
          case "drop":
            return [
              ["", ["delete-tablespace"]],
              ["", []],
              ["", ["delete-tablespace"]],
            ];
          case "start":
            return [
              ["scan", ["default-directories", "directory-config"]],
              ["read-id", []],
              ["map", ["open-by-found-path"]],
              [new Set(ids).size < ids.length ? "is-duplicate:yes stop" : "is-duplicate:no", []],
            ];
          case "extend-system":
            return [["", ["extend-system"]], GROW];
          case "extend-undo":
            return [["", ["undo-extend-width"]], ["", ["extend-undo", "extend-ibd"]], GROW];
          default:
            return [["", []]];
        }
      };

      // WHEN
      const shown = frames.map((frame) => [
        frame.path.map(({ step, answer }) => (answer ? `${step}:${answer}` : step)).join(" "),
        rulesOf(frame),
      ]);

      // THEN
      expect(shown).toEqual(expected());
    });
  });

  it("starts with the system tablespace of 12 MiB, two undo tablespaces of 16 MiB, and the table a as its creation with one index leaves it", () => {
    // GIVEN
    const { disk, memory } = firstServer();
    const created = after(firstServer(), [
      { kind: "drop", table: "a" },
      { kind: "create", table: "a", indexes: 1 },
    ]);

    // WHEN
    const files = disk.files.map(({ path, kind, pages, id, flags }) => [path, kind, pages, id, flags]);

    // THEN
    expect(files).toEqual([
      ["ibdata1", "system", 12 * MIB, 0, 0x0800],
      ["minesql.ibd", "shared", undefined, 0xfffffffe, 0x0800],
      ["undo_001", "undo", 16 * MIB, 0xffffffef, 0],
      ["undo_002", "undo", 16 * MIB, 0xffffffee, 0],
      ["shop/a.ibd", "table", 5, 5, 0x0021],
    ]);
    expect(fileAt(disk, "shop/a.ibd")?.body).toEqual(fileAt(created.disk, "shop/a.ibd")?.body);
    expect([disk.maxSpaceId, disk.ddlLog, disk.tables]).toEqual([5, [], [{ name: "a", spaceId: 5, roots: [2] }]]);
    expect(memory).toEqual({ undoWidth: 16, hasExtendedUndo: false });
  });

  it("ends every operation with a result, and has an example for each kind of operation but the removal", async () => {
    // GIVEN
    const kinds = new Set(examples.map(({ operation }) => operation.kind));

    // WHEN
    const results = examples.map(({ server, operation }) => run(server, operation).at(-1)?.result);

    // THEN
    expect(results.every((result) => result !== undefined)).toBe(true);
    expect(kinds).toEqual(new Set(["create", "drop", "start", "extend-system", "extend-undo"]));
    await everyOperation(({ frames }) => expect(frames.at(-1)?.result).toBeDefined());
  });

  it("takes no request for a table or an extension while the server is stopped", () => {
    // GIVEN
    const stopped = after(firstServer(), [{ kind: "stop" }]);
    const requests: Operation[] = [
      { kind: "create", table: "b", indexes: 1 },
      { kind: "drop", table: "a" },
      { kind: "extend-system" },
      { kind: "extend-undo", gap: "slow" },
      { kind: "stop" },
    ];

    // WHEN
    const taken = requests.filter((operation) => canRun(stopped, operation) || run(stopped, operation).length > 0);

    // THEN
    expect(taken).toEqual([]);
  });

  it("gives a new table the largest tablespace ID of the dictionary header plus 1, which no file has had", async () => {
    // GIVEN
    const given = new Set([firstServer().disk.maxSpaceId]);

    await everyOperation(
      of("create", ({ before, now }) => {
        // WHEN
        const id = now.disk.maxSpaceId;

        // THEN
        expect(id).toBe(before.disk.maxSpaceId + 1);
        expect(before.disk.files.some((file) => file.id === id)).toBe(false);
        given.add(id);
      }),
    );
    expect(given.size).toBeGreaterThan(1);
  });

  it("creates the file of a table with 5 pages, its flags, and two segments and a root page for each index", async () => {
    await everyOperation(
      of("create", ({ before, frames, now }, { table: name, indexes }) => {
        // GIVEN
        const path = pathOf(name);
        if (fileAt(before.disk, path) !== undefined) return;

        // WHEN
        const file = fileAt(now.disk, path) as DataFile;
        const body = file.body as Body;

        // THEN
        expect([file.pages, file.flags, file.id]).toEqual([5, 0x0021, now.disk.maxSpaceId]);
        expect(body.inodes.map(({ id }) => id)).toEqual(Array.from({ length: indexes * 2 }, (_, at) => at + 1));
        expect(body.inodes.map(({ of: kind }) => kind)).toEqual(
          Array.from({ length: indexes }, () => ["branch", "leaf"]).flat(),
        );
        expect(body.nextSegmentId).toBe(indexes * 2 + 1);
        expect(body.roots).toEqual(
          Array.from({ length: indexes }, (_, index) => ({ page: 2 + index, index, headers: 2 })),
        );
        expect(now.disk.tables.find((one) => one.name === name)).toEqual({
          name,
          spaceId: file.id,
          roots: body.roots.map(({ page }) => page),
        });
        expect(partOf(frames, "file-place")).toBe("rows.テーブルごとのテーブルスペース");
        expect(partOf(frames, "flags-by-kind")).toBe("rows.テーブルごとのテーブルスペース (DYNAMIC)");
        expect(partOf(frames, "allocate-page")).toBe("cases.6");
        expect(frames.filter((frame) => rulesOf(frame).includes("inode-page-refill"))).toHaveLength(1);
        expect(frames.filter(({ note }) => note.includes("使用ページ数は 0 で 32 未満"))).toHaveLength(indexes);
        expect(now.disk.files.filter((one) => one.path !== path)).toEqual(before.disk.files);
        expect(now.disk.tables.filter((one) => one.name !== name)).toEqual(before.disk.tables);
      }),
    );
  });

  it("writes the two segment headers of an index to its root page one after the other, and leaves those of the indexes before", async () => {
    await everyOperation(
      of("create", ({ before, frames }, { table: name, indexes }) => {
        // GIVEN
        const path = pathOf(name);
        if (fileAt(before.disk, path) !== undefined) return;
        const full = (count: number): number[] => Array.from({ length: count }, () => 2);
        // The steps of an index: the inode of the branch segment, its first page, its header, the inode of the leaf segment, its header
        const ofIndex = (index: number): number[][] => [[], [0], [1], [1], [2]].map((own) => [...full(index), ...own]);

        // WHEN
        const headers = frames.map(({ server }) =>
          (fileAt(server.disk, path)?.body?.roots ?? []).map((root) => root.headers),
        );

        // THEN
        expect(headers).toEqual([
          [],
          [],
          [],
          ...Array.from({ length: indexes }, (_, index) => ofIndex(index)).flat(),
          full(indexes),
          full(indexes),
        ]);
      }),
    );
  });

  it("records the deletion of the file of a new table before the file is there, and until the commit", async () => {
    await everyOperation(
      of("create", ({ before, frames, now }, { table: name }) => {
        // GIVEN
        const path = pathOf(name);
        if (fileAt(before.disk, path) !== undefined) return;
        const record = { path, on: "rollback" };

        // WHEN
        const recorded = frames.map(({ server }) => server.disk.ddlLog.some((one) => one.path === path));
        const present = frames.map(({ server }) => fileAt(server.disk, path) !== undefined);

        // THEN
        expect(recorded).toEqual([false, ...frames.slice(2).map(() => true), false]);
        expect(present).toEqual([false, ...frames.slice(1).map(() => true)]);
        expect(frames[1].server.disk.ddlLog).toContainEqual(record);
        expect(now.disk.ddlLog).toEqual(before.disk.ddlLog);
      }),
    );
  });

  it("ends the creation of a table with an error before the DDL log where a file is at its path", async () => {
    await everyOperation(
      of("create", ({ before, frames, now }, { table: name }) => {
        // GIVEN
        const path = pathOf(name);
        if (fileAt(before.disk, path) === undefined) return;

        // WHEN
        const logs = frames.map(({ server }) => server.disk.ddlLog);

        // THEN
        expect(logs.every((log) => log === before.disk.ddlLog)).toBe(true);
        expect(now.disk.files).toEqual(before.disk.files);
        expect(now.disk.tables).toEqual(before.disk.tables);
        expect(frames.at(-1)?.result).toContain("エラー");
        expect(frames.flatMap(({ path: visits }) => visits.map(({ step }) => step))).toEqual([
          "assign-id",
          "create-file",
        ]);
      }),
    );
  });

  it("deletes the file of a dropped table only after the commit, by the record of the DDL log", async () => {
    await everyOperation(
      of("drop", ({ before, frames, now }, { table: name }) => {
        // GIVEN
        const path = pathOf(name);

        // WHEN
        const present = frames.map(({ server }) => fileAt(server.disk, path) !== undefined);
        const recorded = frames.map(({ server }) =>
          server.disk.ddlLog.some((one) => one.path === path && one.on === "commit"),
        );
        const defined = frames.map(({ server }) => server.disk.tables.some((one) => one.name === name));

        // THEN
        expect(present).toEqual([true, true, false]);
        expect(recorded).toEqual([true, true, false]);
        expect(defined).toEqual([true, false, false]);
        expect(now.disk.maxSpaceId).toBe(before.disk.maxSpaceId);
      }),
    );
  });

  it("reads at a startup the tablespace ID of every .ibd file and undo file, and of no other file", async () => {
    await everyOperation(
      of("start", ({ before, frames }) => {
        // GIVEN
        const expected = before.disk.files.filter(({ path }) => path !== SYSTEM).map(({ id, path }) => ({ id, path }));

        // WHEN
        const found = frames.map((frame) => frame.found);

        // THEN
        expect(found[0]).toBeUndefined();
        expect(found.slice(1).every((one) => JSON.stringify(one) === JSON.stringify(expected))).toBe(true);
      }),
    );
  });

  it("stops a startup exactly where two files have one tablespace ID, and starts the server otherwise", async () => {
    const seen = new Set<boolean>();
    await everyOperation(
      of("start", ({ before, frames, now }) => {
        // GIVEN
        const ids = before.disk.files.filter(({ path }) => path !== SYSTEM).map(({ id }) => id);
        const isDuplicate = new Set(ids).size < ids.length;

        // WHEN
        const steps = frames.flatMap(({ path }) =>
          path.map(({ step, answer }) => (answer ? `${step}:${answer}` : step)),
        );

        // THEN
        expect(steps).toEqual([
          "scan",
          "read-id",
          "map",
          ...(isDuplicate ? ["is-duplicate:yes", "stop"] : ["is-duplicate:no"]),
        ]);
        expect(now.memory).toEqual(isDuplicate ? undefined : { undoWidth: 16, hasExtendedUndo: false });
        expect(now.disk).toBe(before.disk);
        seen.add(isDuplicate);
      }),
    );
    expect(seen).toEqual(new Set([true, false]));
  });

  it("extends the system tablespace by 64 MiB each time", async () => {
    await everyOperation(
      of("extend-system", ({ before, now }) => {
        // GIVEN
        const pages = pagesOf(before, SYSTEM);

        // WHEN
        const grown = pagesOf(now, SYSTEM);

        // THEN
        expect(grown).toBe(pages + 64 * MIB);
        expect(now.disk.files.filter(({ path }) => path !== SYSTEM)).toEqual(
          before.disk.files.filter(({ path }) => path !== SYSTEM),
        );
      }),
    );
  });

  it("extends an undo tablespace by the larger of the width of a table of its size and the changed width for undo tablespaces", async () => {
    await everyOperation(
      of("extend-undo", ({ before, frames, now }, { gap }) => {
        // GIVEN
        const pages = pagesOf(before, UNDO);
        const memory = before.memory as NonNullable<Server["memory"]>;
        const changed = undoWidthAfter(memory.undoWidth, memory.hasExtendedUndo ? gap : "slow");
        const byTable = tableGrowth(pages);

        // WHEN
        const grown = (pagesOf(now, UNDO) - pages) / MIB;

        // THEN
        expect(now.memory).toEqual({ undoWidth: changed.width, hasExtendedUndo: true });
        expect(grown).toBe(Math.max(byTable.growth, changed.width));
        expect(changed.width).toBeGreaterThanOrEqual(16);
        expect(changed.width).toBeLessThanOrEqual(256);
        expect(partOf(frames, "undo-extend-width")).toBe(changed.part);
        expect(partOf(frames, "extend-ibd")).toBe(byTable.part);
        expect(pagesOf(now, UNDO) % MIB).toBe(0);
      }),
    );
  });

  it("extends an undo tablespace as the example of the specification: 16, 32 and 64 MiB every 50 milliseconds, then 32 MiB a second later", () => {
    // GIVEN
    const gaps = ["slow", "quick", "quick", "slow"] as const;

    // WHEN
    const sizes = gaps.map((_, at) =>
      pagesOf(
        after(
          firstServer(),
          gaps.slice(0, at + 1).map((gap) => ({ kind: "extend-undo", gap })),
        ),
        UNDO,
      ),
    );

    // THEN
    expect(sizes.map((pages) => pages / MIB)).toEqual([16 + 16, 32 + 32, 64 + 64, 128 + 32]);
  });

  it("puts a copy with the tablespace ID of its source at the path of another table, and removes only such a copy", async () => {
    await everyOperation(({ before, operation, now }) => {
      // GIVEN
      if (operation.kind !== "place" && operation.kind !== "remove") return;
      const path = operation.kind === "place" ? pathOf(operation.to) : operation.path;

      // WHEN
      const placed = fileAt(now.disk, path);

      // THEN
      if (operation.kind === "place") {
        expect(fileAt(before.disk, path)).toBeUndefined();
        expect(placed).toEqual({ ...fileAt(before.disk, pathOf(operation.from)), path, isPlaced: true });
      } else {
        expect(fileAt(before.disk, path)?.isPlaced).toBe(true);
        expect(placed).toBeUndefined();
      }
      expect([now.disk.maxSpaceId, now.disk.tables, now.disk.ddlLog, now.memory]).toEqual([
        before.disk.maxSpaceId,
        before.disk.tables,
        before.disk.ddlLog,
        before.memory,
      ]);
    });
  });
});
