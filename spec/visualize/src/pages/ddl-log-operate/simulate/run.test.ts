import * as fc from "fast-check";
import { describe, expect, it } from "vite-plus/test";
import { isInRules, missingEdgesIn } from "../../operate/testing/model-checks";
import { examples } from "../examples";
import { flows, rules } from "../model-text";
import { ruleTitle } from "../rule-title";
import {
  COLUMN_LIMIT,
  emptyServer,
  recordsOf,
  replayedOf,
  type Server,
  startServer,
  type Statement,
  type Thread,
} from "../server";
import { everyOperation, moves, play } from "../testing/play";
import { after, canRun, type Operation, operationText, run, runAll } from "./run";
import type { Frame } from "./trace";

/** The rules of each step, in the order in which the step shows them. */
const rulesOf = (frames: readonly Frame[]): string[] =>
  frames.map(({ rules: shown = [] }) =>
    shown.map(({ rule, part }) => (part === undefined ? rule : `${rule}/${part}`)).join(" "),
  );

const [advance, commit, rollBack, replay]: Operation[] = [
  { kind: "advance" },
  { kind: "commit" },
  { kind: "roll back" },
  { kind: "replay" },
];
const [crash, start]: Operation[] = [{ kind: "crash" }, { kind: "start" }];
const begin = (statement: Statement): Operation => ({ kind: "begin", statement });
const times = (count: number, operation: Operation): Operation[] => Array.from({ length: count }, () => operation);
const create: Statement = { kind: "create", name: "u" };
const drop: Statement = { kind: "drop", name: "t" };
const rename: Statement = { kind: "rename", name: "t", to: "v" };
const toRecord: Operation = { kind: "advance to record" };
const switchTo = (thread: Thread): Operation => ({ kind: "switch", thread });
const failDelete = { kind: "fail next delete", isOn: true } as const;
/** The thread 11 stopped before it deletes the record of the first B+Tree of `u`, and the thread 12 dropped `t`. */
const twoThreads = after(startServer(), [
  begin(create),
  ...times(3, advance),
  toRecord,
  switchTo(12),
  begin(drop),
  ...times(2, advance),
]);
/** A server that dropped the table `t`, whose file it failed to delete. */
const leftServer = after(startServer(), [failDelete, begin(drop), advance, advance, commit, replay, replay]);

/** The tables of the server, in the form of those that the rules call for. */
const tablesOf = ({ files, formats, metadata }: Server) => {
  const ids = new Set([...files.map(({ space }) => space), ...formats.map(({ table }) => table), ...metadata]);
  return [...ids]
    .toSorted((one, other) => one - other)
    .map((id) => {
      const file = files.find(({ space }) => space === id);
      return {
        id,
        file: file?.name,
        trees: file?.trees.length ?? 0,
        format: formats.find(({ table }) => table === id)?.name,
        hasMetadata: metadata.includes(id),
        isLeft: file?.isLeft,
      };
    });
};

const everyReplay = (server: Server): Server => {
  let now = server;
  while (canRun(now, replay)) now = after(now, [replay]);
  return now;
};
/** What stays after a crash, without the counters. */
const onDisk = ({ files, definitions, metadata, log }: Server) => ({ files, definitions, metadata, log });

const SCENES: Record<string, string> = {
  "a tree that the replay frees": "replay-free-tree",
  "a file that the replay renames back": "record-contents/rows.3",
  "a row of the backup that the replay removes": "record-contents/rows.4",
  "an internal format that the replay renames back": "record-contents/rows.5",
  "an internal format that the replay discards": "record-contents/rows.6",
  "a record on an internal format at the startup": "replay-format-at-startup",
  "a DDL that the startup rolls back": "rollback-dictionary-first",
  "a table that a rollback takes away": "create-rollback",
  "a deletion after a commit": "drop-table.delete-file",
  "a deletion that is rolled back": "drop-table.is-committed:no",
  "a deletion of a file that fails": "replay-failure",
  "a replay that leaves the records of another thread": "log-keys",
  "a table with more columns than the limit": "create-column-limit",
};

const isOverColumnLimit = (operation: Operation): boolean =>
  operation.kind === "begin" && operation.statement.kind === "create" && operation.statement.isOverColumnLimit === true;

/** Whether the DDL of the thread ends in the operation. */
const isEndOfDdl = (operation: Operation): boolean =>
  operation.kind === "commit" || operation.kind === "roll back" || isOverColumnLimit(operation);

// The tests with random operations can take longer than the default of 5 seconds on a slow machine
describe("run", { timeout: 60_000 }, () => {
  it("reaches every scene in the lists of one run of a property", async () => {
    // GIVEN the same lists every time
    const lists = await fc.sample(moves, { numRuns: 1000, seed: 1 });

    // WHEN
    const passed = new Set<string>();
    for (const list of lists) {
      play(list, ({ frames }) => {
        for (const shown of rulesOf(frames)) for (const rule of shown.split(" ")) passed.add(rule);
        for (const { flow, step, answer } of frames.flatMap(({ path }) => path))
          passed.add(`${flow}.${step}${answer ? `:${answer}` : ""}`);
      });
    }

    // THEN
    expect(Object.keys(SCENES).filter((scene) => !passed.has(SCENES[scene]))).toEqual([]);
  });

  it("has the files, the internal formats and the backup that the rules call for", () => {
    return everyOperation(({ now, expected }) => {
      // WHEN
      const tables = tablesOf(now);

      // THEN
      const called = [...expected.tables]
        .toSorted(([one], [other]) => one - other)
        .map(([id, { file, ...table }]) => ({ id, ...table, file: file && `${file}.ibd` }))
        .filter(({ file, format, hasMetadata }) => file !== undefined || format !== undefined || hasMetadata);
      expect(tables).toEqual(called);
      expect(now.definitions.map(({ table, name }) => [table, name]).toSorted()).toEqual(
        [...expected.names].toSorted(),
      );
    });
  });

  it("has the records in the DDL log that the rules call for", () => {
    return everyOperation(({ now, expected }) => {
      // WHEN
      const log = now.log.map(({ id, thread, kind, pending }) => ({ id, thread, kind, pending }));

      // THEN
      expect(log).toEqual(expected.log);
      expect(now.nextRecord).toBe(expected.nextRecord);
    });
  });

  it("leaves the files as the committed definitions say once no DDL is in progress", () => {
    return everyOperation(({ now }) => {
      // GIVEN
      if (now.phase !== "idle" || now.other.phase !== "idle") return;

      // WHEN
      const files = now.files
        .filter(({ isLeft }) => isLeft !== true)
        .map(({ space, name, trees }) => [space, name, trees.length])
        .toSorted();

      // THEN
      expect(files).toEqual(now.definitions.map(({ table, name }) => [table, `${name}.ibd`, 2]).toSorted());
      expect(now.log).toEqual([]);
    });
  });

  it("never has two files of the same name", () => {
    return everyOperation(({ now }) => {
      // WHEN
      const names = now.files.map(({ name }) => name);

      // THEN
      expect(new Set(names).size).toBe(names.length);
    });
  });

  it("fails one deletion of a file at most, and says that a committed statement succeeded all the same", () => {
    return everyOperation(({ now, expected }) => {
      // GIVEN
      const resultOf = (thread: Thread) => {
        if (expected.isError(thread)) return "エラー";
        return expected.isSuccess(thread) ? "成功" : undefined;
      };

      // THEN
      expect(now.failsNextDelete).toBe(expected.failsNextDelete);
      expect(now.thread).toBe(expected.thread);
      for (const { thread, result } of [now, now.other]) expect(result).toBe(resultOf(thread));
    });
  });

  it("makes nothing at any step for a CREATE TABLE with more columns than the limit, and ends it as an error", () => {
    return everyOperation(({ operation, frames, before, now }) => {
      // GIVEN
      if (!isOverColumnLimit(operation)) return;
      const made = ({ log, files, formats, definitions, metadata }: Server) => ({
        log,
        files,
        formats,
        definitions,
        metadata,
      });

      // THEN
      for (const { server } of frames) expect(made(server)).toEqual(made(before));
      for (const { server } of frames) expect(server.ddl?.done ?? 0).toBe(0);
      expect(now).toEqual({ ...before, result: "エラー" });
    });
  });

  it("shows the rule on the limit of the columns at one step of a CREATE TABLE that exceeds it, and nowhere else", () => {
    return everyOperation(({ operation, frames }) => {
      // WHEN
      const shown = frames.filter(({ rules: own = [] }) => own.some(({ rule }) => rule === "create-column-limit"));

      // THEN
      expect(shown.length).toBe(isOverColumnLimit(operation) ? 1 : 0);
    });
  });

  it("has the limit of the columns that the model states", () => {
    // THEN
    expect(rules["create-column-limit"].quantities).toMatchObject([{ op: ">", value: COLUMN_LIMIT }]);
  });

  it("shows at each step of a CREATE TABLE with too many columns the rules that the step follows", () => {
    // WHEN
    const frames = runAll(startServer(), [begin({ ...create, isOverColumnLimit: true })]);

    // THEN
    expect(rulesOf(frames)).toEqual(["transaction-start", "create-column-limit", "", "replay-after-commit"]);
    expect(frames[1].note).toBe(
      "カラムの数が 1018 で、上限の 1017 を超える。DDL ログの記録も、ファイルも、内部形式も作らない",
    );
  });

  it("shows the rule on a failure when a deletion fails after the end of a DDL, and not at the startup", () => {
    return everyOperation(({ operation, frames, before }) => {
      // GIVEN
      const isFailed = frames.some(({ server }) => before.failsNextDelete && !server.failsNextDelete);
      const isReplay = operation.kind === "replay" || operation.kind === "replay and crash";

      // WHEN
      const shown = frames.map(({ rules: own = [] }) => own.some(({ rule }) => rule === "replay-failure"));

      // THEN
      const isAtEnd = isReplay && isFailed && before.phase === "replaying";
      expect(shown).toEqual(frames.map((_, at) => isAtEnd && at === 0));
    });
  });

  it("shows the rule on the removal of a record when a replay removes one, failed or not, at the startup too", () => {
    return everyOperation(({ operation, frames, before }) => {
      // GIVEN
      const isReplay = operation.kind === "replay" || operation.kind === "replay and crash";
      const sizes = [before, ...frames.map(({ server }) => server)].map(({ log }) => log.length);

      // WHEN
      const shown = frames.map(({ rules: own = [] }) => own.some(({ rule }) => rule === "replay-one-by-one"));

      // THEN
      expect(shown).toEqual(frames.map((_, at) => isReplay && sizes[at + 1] < sizes[at]));
    });
  });

  it("waits for a replay only while the DDL log has a record that it takes, and has no DDL after the replay", () => {
    return everyOperation(({ now }) => {
      // THEN
      if (now.phase === "replaying" || now.phase === "starting") expect(replayedOf(now).length).toBeGreaterThan(0);
      if (now.phase === "idle") expect(now.ddl).toBeUndefined();
    });
  });

  it("says at the end of a DDL whether it was committed or rolled back", () => {
    return everyOperation(({ operation, frames }) => {
      // GIVEN
      if (operation.kind !== "commit" && operation.kind !== "roll back") return;

      // THEN
      expect(frames[0].server.ddl?.end).toBe(operation.kind === "commit" ? "committed" : "rolled back");
    });
  });

  it("replays the newest record of the thread, or of all at the startup, and removes that one alone", () => {
    return everyOperation(({ operation, before, now }) => {
      // GIVEN
      if (operation.kind !== "replay") return;
      const newest = Math.max(...replayedOf(before).map(({ id }) => id));

      // THEN
      expect(now.log).toEqual(before.log.filter(({ id }) => id !== newest));
    });
  });

  it("ends the same when a crash comes between the replay of a record and its removal", () => {
    return everyOperation(({ before, operation }) => {
      // GIVEN a deletion that does not fail, since the replay after the crash would do one that fails again, and no
      // DDL of the other thread, which the crash would cut
      if (operation.kind !== "replay" || before.failsNextDelete || before.other.ddl !== undefined) return;

      // WHEN
      const crashed = everyReplay(after(before, [{ kind: "replay and crash" }, start]));

      // THEN
      expect(onDisk(crashed)).toEqual(onDisk(everyReplay(before)));
    });
  });

  it("leaves the disk as it is at a crash, and nothing in the memory", () => {
    return everyOperation(({ operation, before, now }) => {
      // GIVEN
      if (operation.kind !== "crash") return;

      // THEN
      expect(onDisk(now)).toEqual(onDisk(before));
      expect(now.formats).toEqual([]);
    });
  });

  it("leaves the records and the table of the other thread as they are, except at a crash and the startup", () => {
    return everyOperation(({ operation, before, now }) => {
      // GIVEN
      if (operation.kind === "switch" || now.phase === "stopped") return;
      if (before.phase === "stopped" || before.phase === "starting") return;
      const { thread, ddl } = before.other;
      const ofOther = ({ files, formats, metadata, definitions }: Server) => ({
        files: files.filter(({ space }) => space === ddl?.table),
        formats: formats.filter(({ table }) => table === ddl?.table),
        metadata: metadata.filter((table) => table === ddl?.table),
        definitions: definitions.filter(({ table }) => table === ddl?.table),
      });

      // THEN
      expect(recordsOf(now, thread)).toEqual(recordsOf(before, thread));
      expect(ofOther(now)).toEqual(ofOther(before));
      expect(now.other).toEqual(before.other);
    });
  });

  it("leaves no record of any thread once the replay at the startup is over", () => {
    return everyOperation(({ before, now }) => {
      // GIVEN
      if (before.phase !== "starting" && before.phase !== "stopped") return;
      if (now.phase !== "idle") return;

      // THEN
      expect(now.log).toEqual([]);
      expect(now.other).toEqual({ thread: before.other.thread, phase: "idle" });
    });
  });

  it("shows the rule on the key when a DDL ends while the log has records of the other thread, and only then", () => {
    return everyOperation(({ operation, frames, before }) => {
      // GIVEN
      const isEnd = isEndOfDdl(operation);
      const hasOthers = recordsOf(before, before.other.thread).length > 0;

      // WHEN
      const shown = frames.map(({ rules: own = [] }) => own.some(({ rule }) => rule === "log-keys"));

      // THEN
      expect(shown).toEqual(frames.map((_, at) => isEnd && hasOthers && at === frames.length - 1));
    });
  });

  it("says of the other thread only what holds: the records that it keeps, and one that a replay of all the threads would take", () => {
    return everyOperation(({ operation, frames, before, now }) => {
      // GIVEN
      const isEnd = isEndOfDdl(operation);
      const isReplay = operation.kind === "replay" && before.phase === "replaying";
      const others = recordsOf(before, before.other.thread);
      const isTold = others.length > 0 && (isReplay || (isEnd && now.phase === "replaying"));
      const isTakenWithout = before.other.phase === "ddl" && others.some(({ pending }) => pending !== "deleted");

      // WHEN
      const notes = frames.map(({ note = "" }) => note).join("\n");

      // THEN
      const kept = notes.match(/スレッド (\d+) の記録 (\d+) 件は、/);
      expect(kept?.slice(1)).toEqual(isTold ? [`${before.other.thread}`, `${others.length}`] : undefined);
      expect(notes.includes("スレッドの ID で絞らなければ")).toBe(isEnd && isTakenWithout);
      if (isEnd) expect(notes.includes("何も再生しない")).toBe(now.phase === "idle");
      expect(notes).not.toMatch(/。$/m);
    });
  });

  it("says at the startup that the thread of a record does not matter when both threads have records", () => {
    return everyOperation(({ operation, frames, now }) => {
      // GIVEN
      if (operation.kind !== "start") return;
      const isOfBoth = [now, now.other].every(({ thread }) => recordsOf(now, thread).length > 0);

      // THEN
      expect(frames.some(({ note }) => note?.includes("どのスレッドの記録かによらず"))).toBe(isOfBoth);
    });
  });

  it("changes only which thread the operations go to at a switch", () => {
    return everyOperation(({ operation, before, now }) => {
      // GIVEN
      if (operation.kind !== "switch") return;
      const threadsOf = ({ thread, phase, ddl, result, other }: Server) =>
        [{ thread, phase, ddl, result }, other].toSorted((one, another) => one.thread - another.thread);

      // THEN
      expect(threadsOf(now)).toEqual(threadsOf(before));
      expect(now).toEqual({
        ...before,
        thread: now.thread,
        phase: now.phase,
        ddl: now.ddl,
        result: now.result,
        other: now.other,
      });
      expect(now.thread).toBe(before.other.thread);
    });
  });

  it("never has the DDL of both threads on a table of the same name", () => {
    return everyOperation(({ now }) => {
      // GIVEN
      const names = [now, now.other].map(({ ddl }) =>
        ddl === undefined ? [] : [ddl.statement.name, ...(ddl.statement.kind === "rename" ? [ddl.statement.to] : [])],
      );

      // THEN
      expect(names[0].filter((name) => names[1].includes(name))).toEqual([]);
    });
  });

  it("rolls back at the startup the DDL that a crash cut, and no other", () => {
    return everyOperation(({ operation, before, now }) => {
      // GIVEN
      if (operation.kind !== "start") return;

      // THEN
      expect(now.definitions).toEqual(before.definitions);
      expect(now.log).toEqual(
        before.log.filter(({ pending }) => pending !== "inserted").map((record) => ({ ...record, pending: undefined })),
      );
    });
  });

  it("shows only what the model has, and the result at the last step alone", () => {
    return everyOperation(({ frames }) => {
      // WHEN
      const shown = frames.flatMap(({ rules: own = [] }) => own);

      // THEN
      expect(missingEdgesIn(flows, frames)).toEqual([]);
      expect(shown.filter((ref) => !isInRules(rules, ref))).toEqual([]);
      expect(shown.map(({ rule }) => ruleTitle(rule))).not.toContain("");
      expect(frames.map(({ result }) => result !== undefined)).toEqual(frames.map((_, at) => at === frames.length - 1));
      // A step shows the figure of a rule once
      for (const { rules: own = [] } of frames) expect(new Set(own.map(({ rule }) => rule)).size).toBe(own.length);
    });
  });

  it.each<[string, Server, Operation]>([
    ["creates a table whose name is taken", startServer(), begin({ kind: "create", name: "t" })],
    ["drops a table that is not there", startServer(), begin({ kind: "drop", name: "u" })],
    ["renames a table that is not there", startServer(), begin({ kind: "rename", name: "u", to: "v" })],
    ["renames a table to a name that is taken", startServer(), begin({ kind: "rename", name: "t", to: "t" })],
    ["starts another DDL while one is in progress", after(startServer(), [begin(create)]), begin(drop)],
    ["goes on without a DDL", startServer(), advance],
    ["goes past the last step", after(startServer(), [begin(drop), advance, advance]), advance],
    ["commits before the last step", after(startServer(), [begin(create), advance]), commit],
    ["rolls back without a DDL", startServer(), rollBack],
    ["replays without a record", startServer(), replay],
    ["crashes when it has stopped", after(startServer(), [crash]), crash],
    ["starts while it runs", startServer(), start],
    ["creates a table whose name a left file has", leftServer, begin({ kind: "create", name: "t" })],
    [
      "renames a table to a name that a left file has",
      after(leftServer, [begin(create), ...times(5, advance), commit]),
      begin({ kind: "rename", name: "u", to: "t" }),
    ],
    ["switches to the thread that is already chosen", startServer(), switchTo(11)],
    ["switches the thread while the server is stopped", after(startServer(), [crash]), switchTo(12)],
    ["switches the thread at the startup", after(twoThreads, [commit, crash, start]), switchTo(11)],
    ["creates the table that the other thread is creating", after(twoThreads, [rollBack]), begin(create)],
    [
      "renames a table to the name that the other thread is creating",
      after(twoThreads, [rollBack]),
      begin({ kind: "rename", name: "t", to: "u" }),
    ],
    ["drops the table that the other thread is dropping", after(twoThreads, [switchTo(11), rollBack]), begin(drop)],
    ["stops at a record that the step does not write", after(startServer(), [begin(create), advance]), toRecord],
    [
      "stops at a record of a DROP TABLE, which another transaction does not insert",
      after(startServer(), [begin(drop)]),
      toRecord,
    ],
    ["stops again at the same record", after(startServer(), [begin(create), toRecord]), toRecord],
    ["stops at a record past the last step", after(startServer(), [begin(create), ...times(5, advance)]), toRecord],
    [
      "commits before the DDL has deleted its last record",
      after(startServer(), [begin(create), ...times(4, advance), toRecord]),
      commit,
    ],
    ["makes a deletion fail that already does", after(startServer(), [failDelete]), failDelete],
  ])("does nothing for an operation that %s", (_, server, operation) => {
    // WHEN
    const frames = run(server, operation);

    // THEN
    expect(canRun(server, operation)).toBe(false);
    expect(frames).toEqual([]);
  });

  describe("examples", () => {
    const of = (title: string): Frame[] => {
      const example = examples.find((one) => one.title === title);
      if (example === undefined) throw new Error(`no example ${title}`);
      return runAll(example.server, example.operations);
    };
    /** The IDs and the kinds of the records that a step replays, by the order of the steps. */
    const replayed = (frames: readonly Frame[]): string[] =>
      frames.flatMap(({ text, focus, server }) =>
        text?.endsWith("を再生する")
          ? server.log.filter(({ id }) => id === focus?.records?.[0]).map(({ id, kind }) => `${id} ${kind}`)
          : [],
      );

    it("runs every operation of every example", () => {
      for (const { server, operations } of examples)
        operations.reduce((now, operation) => {
          // THEN
          expect(canRun(now, operation)).toBe(true);
          return after(now, [operation]);
        }, server);
    });

    it("undoes a CREATE TABLE that failed, from the newest of the 4 records", () => {
      // WHEN
      const frames = of("CREATE TABLE が失敗した");

      // THEN
      expect(replayed(frames)).toEqual(["4 B+Tree の解放", "3 B+Tree の解放", "2 内部形式の破棄", "1 ファイルの削除"]);
      expect(frames.at(-1)?.server).toEqual({ ...emptyServer(), nextRecord: 5, nextTable: 2, nextIndex: 3 });
    });

    it("carries out a DROP TABLE that is committed, from the newest of the 2 records", () => {
      // WHEN
      const frames = of("DROP TABLE がコミットした");

      // THEN
      expect(replayed(frames)).toEqual(["6 ファイルの削除", "5 動的メタデータの控えの削除"]);
      expect(onDisk(frames.at(-1)?.server ?? startServer())).toEqual(onDisk(emptyServer()));
    });

    it("ends a DROP TABLE with success when its file cannot be deleted, and removes the record", () => {
      // WHEN
      const frames = of("DROP TABLE の後、ファイルを消せない");

      // THEN
      const write = "write-by-operation/rows.1 kinds-by-operation/rows.1 record-id";
      expect(rulesOf(frames)).toEqual([
        "",
        "transaction-start",
        "",
        write,
        write,
        "transaction-sync write-by-operation/rows.1",
        "replay-after-commit",
        "replay-order record-contents/rows.2 replay-failure",
        "replay-one-by-one",
        "record-contents/rows.4",
        "replay-one-by-one",
      ]);
      expect(replayed(frames)).toEqual(["6 ファイルの削除", "5 動的メタデータの控えの削除"]);
      const { files, ...rest } = onDisk(frames.at(-1)?.server ?? startServer());
      expect(rest).toEqual({ definitions: [], metadata: [], log: [] });
      expect(files).toEqual(startServer().files.map((file) => ({ ...file, isLeft: true })));
      expect(frames.at(-1)?.server.result).toBe("成功");
    });

    it("gives a table its name back when a RENAME TABLE is rolled back", () => {
      // WHEN
      const frames = of("RENAME TABLE をロールバックする");

      // THEN
      expect(replayed(frames)).toEqual(["6 内部形式の名前の変更", "5 ファイルの名前の変更"]);
      expect(frames.at(-1)?.server).toEqual({ ...startServer(), nextRecord: 7 });
    });

    it("clears a CREATE TABLE that a crash cut, without the internal format", () => {
      // WHEN
      const frames = of("CREATE TABLE の途中のクラッシュを、起動時に片付ける");

      // THEN
      expect(replayed(frames)).toEqual(["3 B+Tree の解放", "2 内部形式の破棄", "1 ファイルの削除"]);
      expect(rulesOf(frames)).toEqual([
        "",
        "rollback-dictionary-first write-by-operation/rows.2",
        "replay-ddl-first replay-at-startup",
        "replay-order record-contents/rows.1 replay-free-tree",
        "replay-one-by-one",
        "replay-order replay-format-at-startup",
        "replay-one-by-one",
        "record-contents/rows.2",
        "replay-one-by-one",
        "",
      ]);
      expect(onDisk(frames.at(-1)?.server ?? startServer())).toEqual(onDisk(emptyServer()));
    });

    it("goes on at the startup with a DROP TABLE that was committed before a crash", () => {
      // WHEN
      const frames = of("DROP TABLE のコミットの直後にクラッシュする");

      // THEN
      expect(replayed(frames)).toEqual(["6 ファイルの削除", "5 動的メタデータの控えの削除"]);
      expect(onDisk(frames.at(-1)?.server ?? startServer())).toEqual(onDisk(emptyServer()));
    });

    it("replays a record again when a crash came before its removal", () => {
      // WHEN
      const frames = of("再生の途中でクラッシュし、同じ記録を 2 度再生する");

      // THEN
      expect(replayed(frames)).toEqual([
        "4 B+Tree の解放",
        "3 B+Tree の解放",
        "3 B+Tree の解放",
        "2 内部形式の破棄",
        "1 ファイルの削除",
      ]);
      expect(onDisk(frames.at(-1)?.server ?? startServer())).toEqual(onDisk(emptyServer()));
    });

    it("replays the records of a DROP TABLE alone, and keeps those of another that is not committed", () => {
      // WHEN
      const frames = of("DROP TABLE のコミットの前に、別のスレッドの DROP TABLE が再生する");

      // THEN
      expect(replayed(frames)).toEqual(["12 ファイルの削除", "11 動的メタデータの控えの削除"]);
      const asked = frames.find(({ rules: own }) => own?.some(({ rule }) => rule === "log-keys"));
      expect(asked?.note).toBe(
        "スレッドの ID が 12 の記録 2 件だけを探して再生する。スレッド 11 の記録 2 件は、再生しない。" +
          "スレッドの ID で絞らなければ、記録 10 (ファイルの削除) も再生し、コミットしていない DROP TABLE u のファイルを消すことになる",
      );
      expect(frames.at(-1)?.server).toMatchObject({
        files: [{ name: "u.ibd", trees: [{ of: "主キー" }, { of: "セカンダリインデックス" }] }],
        definitions: [{ name: "u" }],
        log: [],
      });
    });

    it("replays the records of a DROP TABLE alone while another thread is in the middle of a CREATE TABLE", () => {
      // WHEN
      const frames = of("CREATE TABLE の途中に、別のスレッドの DROP TABLE が再生する");

      // THEN
      expect(replayed(frames)).toEqual(["9 ファイルの削除", "8 動的メタデータの控えの削除"]);
      const asked = frames.find(({ rules: own }) => own?.some(({ rule }) => rule === "log-keys"));
      expect(asked?.note).toBe(
        "スレッドの ID が 12 の記録 2 件だけを探して再生する。スレッド 11 の記録 3 件は、再生しない。" +
          "スレッドの ID で絞らなければ、記録 7 (B+Tree の解放) も再生し、作ったばかりの B+Tree を解放することになる",
      );
      const last = frames.at(-1)?.server;
      expect(last).toMatchObject({
        files: [{ name: "u.ibd", trees: [{ of: "主キー" }, { of: "セカンダリインデックス" }] }],
        definitions: [{ name: "u" }],
        log: [],
      });
      expect([last?.result, last?.other.result]).toEqual(["成功", "成功"]);
    });

    it("replays the records of both threads at the startup", () => {
      // WHEN
      const frames = of("2 つのスレッドの DDL がクラッシュで止まり、起動時にどちらの記録も再生する");

      // THEN
      expect(replayed(frames)).toEqual([
        "9 ファイルの削除",
        "8 動的メタデータの控えの削除",
        "7 B+Tree の解放",
        "6 内部形式の破棄",
        "5 ファイルの削除",
      ]);
      expect(frames.map(({ note }) => note)).toContain(
        "残っている 5 件を、どのスレッドの記録かによらず、すべて再生する",
      );
      expect(onDisk(frames.at(-1)?.server ?? startServer())).toEqual(onDisk(emptyServer()));
    });

    it("frees no page for a record whose B+Tree is freed already", () => {
      // WHEN
      const frames = of("再生の途中でクラッシュし、同じ記録を 2 度再生する");

      // THEN
      const freed = frames.filter(({ text }) => text === "B+Tree の解放を再生する");
      expect(rulesOf(freed).map((shown) => shown.includes("replay-free-tree"))).toEqual([true, true, false]);
    });
  });

  it("says that a deletion is not done again only at the removal of the record of one that failed", () => {
    return everyOperation(({ operation, frames, before, now }) => {
      // GIVEN
      if (operation.kind !== "replay") return;
      const removed = before.log.find(({ id }) => !now.log.some((one) => one.id === id));

      // WHEN
      const isSaid = frames.some(({ note }) => note?.includes("やり直さない"));

      // THEN
      const isKept = now.files.some(({ space }) => space === removed?.space);
      expect(isSaid).toBe(removed?.kind === "ファイルの削除" && isKept);
    });
  });

  it("starts a statement on a name that no left file has", () => {
    // GIVEN
    const statement = begin({ kind: "create", name: "u" });
    const created = after(leftServer, [statement, ...times(5, advance), commit]);

    // THEN
    expect(canRun(leftServer, statement)).toBe(true);
    expect(canRun(created, begin({ kind: "rename", name: "u", to: "v" }))).toBe(true);
    expect(canRun(created, begin({ kind: "drop", name: "u" }))).toBe(true);
  });

  it("names the operations that a button or a choice has in other words", () => {
    // WHEN
    const texts = [
      failDelete,
      { ...failDelete, isOn: false },
      advance,
      toRecord,
      switchTo(12),
      begin(rename),
      begin({ kind: "create", name: "u", isOverColumnLimit: true }),
    ].map(operationText);

    // THEN
    expect(texts).toEqual([
      "次のファイルの削除を失敗させる",
      "次のファイルの削除を失敗させない",
      "DDL を 1 ステップ進める",
      "DDL を進め、記録を消す前で止める",
      "スレッド 12 に移る",
      "RENAME TABLE t TO v を始める",
      "CREATE TABLE u (カラムは 1018 個) を始める",
    ]);
  });

  it("deletes a file at the startup when a crash kept the record of the deletion that failed", () => {
    // GIVEN
    const crashed = after(startServer(), [
      failDelete,
      begin(drop),
      advance,
      advance,
      commit,
      { kind: "replay and crash" },
    ]);

    // WHEN
    const started = everyReplay(after(crashed, [start]));

    // THEN
    expect(crashed.files).toMatchObject([{ name: "t.ibd", isLeft: true }]);
    expect(onDisk(started)).toEqual(onDisk(emptyServer()));
    expect(started.result).toBeUndefined();
  });

  it("leaves a file at the startup too, without the rule on the statement", () => {
    // GIVEN
    const stopped = after(startServer(), [begin(drop), advance, advance, commit, crash, failDelete, start]);

    // WHEN
    const [replayed, removed] = runAll(stopped, [replay]);

    // THEN
    expect(rulesOf([replayed, removed])).toEqual(["replay-order record-contents/rows.2", "replay-one-by-one"]);
    expect(removed.server.files).toMatchObject([{ name: "t.ibd", isLeft: true }]);
    expect(removed.note).toContain("やり直さない");
  });

  it("goes on from a record that it stopped at with the deletion alone, as in one step", () => {
    // GIVEN
    const begun = after(startServer(), [begin(create)]);

    // WHEN
    const stopped = runAll(begun, [toRecord]);
    const gone = runAll(stopped.at(-1)?.server ?? begun, [advance]);

    // THEN
    const whole = run(begun, advance);
    expect([...stopped, ...gone].map(({ text, note, rules: own }) => [text, note, own])).toEqual(
      whole.map(({ text, note, rules: own }) => [text, note, own]),
    );
    expect(stopped.at(-1)?.server.ddl?.done).toBe(0);
    expect(stopped.at(-1)?.result).toBe("記録 5 は、DDL のトランザクションがまだ消していない");
    expect(gone.at(-1)?.server).toEqual(whole.at(-1)?.server);
  });

  it.each<[string, Operation[], string | undefined]>([
    ["the format", [begin(create), advance, advance, toRecord], "作ったばかりの内部形式を破棄することになる"],
    ["the file", [begin(create), toRecord], "記録が消えて、DDL がロールバックしても操作を取り消せなくなる"],
    ["no record in between", [begin(create), advance], undefined],
  ])("says what a replay of all the threads would do to %s of the other thread", (_, operations, harm) => {
    // GIVEN
    const server = after(startServer(), [...operations, switchTo(12), begin(drop), advance, advance]);

    // WHEN
    const note = run(server, commit).at(-1)?.note;

    // THEN
    expect(note).toContain("スレッドの ID が 12 の記録 2 件だけを探して再生する");
    expect(note?.split("も再生し、")[1]).toBe(harm);
  });

  it("says what a replay of all the threads would do to a DROP TABLE after its first record, at a DDL without records", () => {
    // GIVEN
    const server = after(startServer(), [begin(drop), advance, switchTo(12), begin(create), ...times(5, advance)]);

    // WHEN
    const note = run(server, commit).at(-1)?.note;

    // THEN
    expect(note).toBe(
      "この DDL のスレッドの記録が無いので、何も再生しない。スレッドの ID で絞らなければ、記録 5 (動的メタデータの控えの削除) も再生し、" +
        "コミットしていない DROP TABLE t のテーブルの行を、動的メタデータの控えから消すことになる",
    );
  });

  it("says at each replay how many records of the other thread it keeps", () => {
    // WHEN
    const notes = runAll(twoThreads, [commit, replay, replay])
      .filter(({ rules: own }) => own?.some(({ rule }) => rule === "replay-one-by-one"))
      .map(({ note }) => note);

    // THEN
    expect(notes).toEqual([
      expect.stringContaining("スレッド 12 の残る記録は 1 件。スレッド 11 の記録 3 件は、DDL ログに残す"),
      expect.stringContaining("再生する記録は、もう無い。スレッド 11 の記録 3 件は、DDL ログに残す"),
    ]);
  });

  it("rolls back at the startup the DDL of both threads, with the way of each when they differ", () => {
    // GIVEN
    const bothCreate = after(startServer(), [
      begin(create),
      advance,
      switchTo(12),
      begin({ kind: "create", name: "v" }),
      advance,
    ]);

    // WHEN
    const [, differing] = runAll(twoThreads, [crash, start]);
    const [, same] = runAll(bothCreate, [crash, start]);

    // THEN
    expect(rulesOf([differing, same])).toEqual([
      "rollback-dictionary-first write-by-operation",
      "rollback-dictionary-first write-by-operation/rows.2",
    ]);
    expect([differing, same].map(({ note }) => note)).toEqual(
      times(2, start).map(() => "進行中だった 2 つの DDL のトランザクションを戻す"),
    );
    expect(differing.focus?.records).toEqual([5, 6, 7]);
  });

  it("names the steps of the flows that the end of a DDL and the replay pass", () => {
    // GIVEN
    const stepsOf = (frames: readonly Frame[]): string[] =>
      frames.flatMap(({ path }) =>
        path.map(({ flow, step, answer }) => `${flow}.${step}${answer ? `:${answer}` : ""}`),
      );
    const dropped = after(startServer(), [begin(drop), advance, advance]);

    // WHEN
    const created = runAll(after(startServer(), [begin(create), ...times(5, advance)]), [
      rollBack,
      ...times(4, replay),
    ]);
    const renamed = runAll(after(startServer(), [begin(rename), ...times(4, advance)]), [commit]);
    const committed = runAll(dropped, [commit, replay, replay]);
    const rolledBack = runAll(dropped, [rollBack]);
    const cut = runAll(after(startServer(), [begin(drop), advance]), [rollBack]);
    const started = runAll(dropped, [commit, crash, start, replay, replay]);

    // THEN
    expect([created, renamed, cut].map(stepsOf)).toEqual([[], [], []]);
    expect(stepsOf(committed)).toEqual(["drop-table.is-committed:yes", "drop-table.delete-file"]);
    expect(stepsOf(rolledBack)).toEqual(["drop-table.is-committed:no"]);
    expect(stepsOf(started)).toEqual([
      "drop-table.is-committed:yes",
      "startup.instruct-dictionary-recovery",
      "startup.rollback-dictionary",
      "startup.instruct-post-recovery",
      "startup.replay-ddl",
      "startup.replay-ddl",
      "startup.replay-ddl",
      "startup.start-background",
    ]);
  });

  it("shows the way of writing a record for a DDL that wrote one", () => {
    // GIVEN
    const one = after(startServer(), [begin(create), advance]);

    // WHEN
    const [rolledBack] = runAll(one, [rollBack]);
    const [, started] = runAll(one, [crash, start]);

    // THEN
    expect(rulesOf([rolledBack, started])).toEqual([
      "write-by-operation/rows.2",
      "rollback-dictionary-first write-by-operation/rows.2",
    ]);
  });

  it("shows at each step of a CREATE TABLE and its rollback the rules that the step follows", () => {
    // WHEN
    const frames = runAll(startServer(), [begin(create), ...times(5, advance), rollBack, ...times(4, replay)]);

    // THEN
    const write = "write-by-operation/rows.2 kinds-by-operation/rows.2 record-id";
    expect(rulesOf(frames)).toEqual([
      "transaction-start",
      write,
      "write-by-operation/rows.2",
      "",
      "",
      `${write} discard-name`,
      "write-by-operation/rows.2",
      "",
      write,
      "write-by-operation/rows.2",
      "",
      write,
      "write-by-operation/rows.2",
      "write-by-operation/rows.2",
      "replay-after-commit create-rollback",
      "replay-order record-contents/rows.1 replay-free-tree",
      "replay-one-by-one",
      "replay-order record-contents/rows.1 replay-free-tree",
      "replay-one-by-one",
      "replay-order record-contents/rows.6",
      "replay-one-by-one",
      "record-contents/rows.2",
      "replay-one-by-one",
    ]);
  });

  it("shows at each step of a DROP TABLE and its commit the rules that the step follows", () => {
    // WHEN
    const frames = runAll(startServer(), [begin(drop), advance, advance, commit, replay, replay]);

    // THEN
    const write = "write-by-operation/rows.1 kinds-by-operation/rows.1 record-id";
    expect(rulesOf(frames)).toEqual([
      "transaction-start",
      "",
      write,
      write,
      "transaction-sync write-by-operation/rows.1",
      "replay-after-commit",
      "replay-order record-contents/rows.2",
      "replay-one-by-one",
      "record-contents/rows.4",
      "replay-one-by-one",
    ]);
  });

  it("writes the new name and the old one into the records of a RENAME TABLE", () => {
    // WHEN
    const frames = runAll(startServer(), [begin(rename), ...times(4, advance), commit]);

    // THEN
    const write = "write-by-operation/rows.2 kinds-by-operation/rows.2 record-id rename-names";
    expect(frames.at(-3)?.server.log).toMatchObject([
      { kind: "ファイルの名前の変更", space: 1, oldPath: "v.ibd", newPath: "t.ibd" },
      { kind: "内部形式の名前の変更", table: 1, oldPath: "v", newPath: "t" },
    ]);
    expect(rulesOf(frames)).toEqual([
      "transaction-start",
      write,
      "write-by-operation/rows.2",
      "",
      write,
      "write-by-operation/rows.2",
      "",
      "transaction-sync write-by-operation/rows.2",
      "replay-after-commit",
    ]);
  });

  it("shows no way of writing a record for a DDL that wrote none", () => {
    // WHEN
    const [rolledBack, asked] = runAll(after(startServer(), [begin(create)]), [rollBack]);
    const [, started] = runAll(after(startServer(), [begin(drop)]), [crash, start]);

    // THEN
    expect(rulesOf([rolledBack, asked, started])).toEqual(["", "replay-after-commit", "rollback-dictionary-first"]);
  });

  it("shows no rolled back DDL at a startup without one", () => {
    // WHEN
    const frames = runAll(startServer(), [crash, start]);

    // THEN
    expect(rulesOf(frames)).toEqual(["", "", "replay-ddl-first replay-at-startup", ""]);
  });

  it("names the file, the internal format and the table in the records of a CREATE TABLE and a DROP TABLE", () => {
    // WHEN
    const created = after(startServer(), [begin(create), ...times(3, advance)]);
    const dropped = after(startServer(), [begin(drop), ...times(2, advance)]);

    // THEN
    expect(created.log).toMatchObject([
      { kind: "ファイルの削除", space: 2, oldPath: "u.ibd" },
      { kind: "内部形式の破棄", table: 2, newPath: "u" },
    ]);
    expect(dropped.log).toMatchObject([
      { kind: "動的メタデータの控えの削除", table: 1 },
      { kind: "ファイルの削除", space: 1, oldPath: "t.ibd" },
    ]);
  });

  it("names the tree, the page and the index of each B+Tree in its record", () => {
    // WHEN
    const { log, files } = after(startServer(), [begin(create), ...times(5, advance)]);

    // THEN
    expect(
      log.filter(({ kind }) => kind === "B+Tree の解放").map(({ space, page, index }) => [space, page, index]),
    ).toEqual(
      files.filter(({ space }) => space === 2).flatMap(({ trees }) => trees.map(({ root, index }) => [2, root, index])),
    );
  });
});
