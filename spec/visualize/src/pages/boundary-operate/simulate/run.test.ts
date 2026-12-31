import * as fc from "fast-check";
import { describe, expect, it } from "vite-plus/test";
import { isInRules } from "../../operate/testing/model-checks";
import { examples } from "../examples";
import { flows, operationOf, rules } from "../model-text";
import { ruleTitle } from "../rule-title";
import { TABLE } from "../scale";
import { type Conditions, type OpenedTable, sqlOf } from "../server";
import { callsOf, engineCompares, hasBuffer, isEquality } from "../testing/by-rules";
import { saidIn, toSay } from "../testing/notes-by-rules";
import { everyStatement, play, scenes } from "../testing/play";
import { rulesOfCall } from "../testing/rules-of-call";
import { actorOf, rulesIn, stepOf, stepsAfter, stepsBefore } from "../testing/steps-by-rules";
import type { Frame } from "./trace";

const plain = examples[0].conditions;
const conditionsWith = (part: Partial<Conditions>): Conditions => ({ ...plain, ...part });

/** What a scan of the range leaves stored in the opened table that the table cache has. */
const leftOf = ({ hasUnused }: Conditions, table = TABLE): number[] =>
  hasUnused ? (callsOf(plain, table).at(-1)?.stored ?? []) : [];

const openedOf = ({ server }: Frame): OpenedTable => {
  if (server.opened === undefined) throw new Error("no table is opened");
  return server.opened;
};

const PARTS: Record<string, string[]> = {
  "search-mode": ["rows.一致", "rows.以上", "rows.前方が一致する最後かその前"],
  "fill-target": ["rows.1", "rows.2"],
  "cache-fill-start": ["rows.1", "rows.2"],
  "first-row": ["rows.1", "rows.2"],
  "stop-filling": ["cases.1", "cases.2", "cases.3", "otherwise"],
  "stopped-call-result": ["rows.1", "rows.2"],
  "give-record-buffer": ["rows.1", "rows.2"],
  "give-range-end": ["cases.1", "cases.2"],
  "who-checks-range-end": ["cases.1", "cases.2", "cases.3", "otherwise", "notes.2"],
  "range-end-by-engine-condition": ["rows.1", "rows.2", "notes.1"],
  "range-end-by-engine-buffer": ["rows.1", "rows.2"],
  "cursor-after-fill": ["notes.4"],
};

// The tests with random statements can take longer than the default of 5 seconds on a slow machine
describe("run", { timeout: 60_000 }, () => {
  it("reaches every part of the rules in the statements of one run of a property", async () => {
    // GIVEN the same statements every time
    const list = await fc.sample(scenes, { numRuns: 1000, seed: 1 });

    // WHEN
    const shown = new Set(list.flatMap((scene) => play(scene).frames.flatMap(rulesIn)));

    // THEN
    const wanted = Object.entries(PARTS).flatMap(([rule, parts]) => parts.map((part) => `${rule}/${part}`));
    expect([...wanted, "discard-stored-rows", "forget-cursor"].filter((one) => !shown.has(one))).toEqual([]);
  });

  it("reads, returns and stores in each call the rows that the rules call for", () => {
    return everyStatement(({ conditions, table, calls }) => {
      // WHEN
      const passed = calls.map((frame) => {
        const { request, read, server, compared } = frame;
        const { cursor, rowCache, buffer } = openedOf(frame);
        return {
          operation: request?.name,
          read,
          row: request?.gives?.isEnd ? undefined : server.received.at(-1),
          stored: hasBuffer(conditions) ? buffer : rowCache,
          cursor: cursor?.at,
          isOutside: compared?.isOutside,
        };
      });

      // THEN
      expect(passed).toEqual(
        callsOf(conditions, table).map(({ operation, read, row, stored, cursor, isOutside }) => ({
          operation,
          read,
          row,
          stored,
          cursor,
          isOutside,
        })),
      );
    });
  });

  it("shows in each call the rules that hold for it", () => {
    return everyStatement(({ conditions, table, calls }) => {
      // GIVEN
      const hasLeft = leftOf(conditions, table).length > 0;

      // THEN
      expect(calls.map(rulesIn)).toEqual(
        callsOf(conditions, table).map((call) => rulesOfCall(conditions, call, hasLeft)),
      );
    });
  });

  it("gives the executor the rows of the statement, and one past the end at most", () => {
    return everyStatement(({ conditions, table, frames }) => {
      // GIVEN
      const { isPoint, isBackward, hasCondition } = conditions;
      const inRange = table.records.flatMap(({ a, b }, at) =>
        (isPoint ? a === 5 : a >= 3 && a <= 12) && (!hasCondition || b % 2 === 0) ? [at] : [],
      );

      // WHEN
      const { received, outside } = frames.at(-1)!.server;

      // THEN
      expect(received.filter((at) => at !== outside)).toEqual(isBackward ? inRange.toReversed() : inRange);
      if (outside !== undefined) expect(received.at(-1)).toBe(outside);
      expect(inRange).not.toContain(outside);
    });
  });

  it("says of each call what the storage engine did, and why it prefetched or not", () => {
    return everyStatement(({ conditions, table, calls }) => {
      // GIVEN
      const left = leftOf(conditions, table).length;

      // THEN
      expect(calls.map(({ note }) => saidIn(note))).toEqual(
        callsOf(conditions, table).map((call) => toSay(conditions, table, call, left)),
      );
      for (const { note } of calls) expect(note.includes("飛ばす")).toBe(saidIn(note).skipped.length > 0);
    });
  });

  it("writes on the border the row that the server receives, and adds none at the end of the rows", () => {
    return everyStatement(({ table, frames, calls }) => {
      const first = frames.indexOf(calls[0]);
      for (const [at, { request, server, compared }] of calls.entries()) {
        // GIVEN
        const before = frames[first + at - 1].server.received;
        const row = server.received.at(-1);

        // THEN
        expect(server.outside).toBe(compared?.isOutside ? row : undefined);
        if (request?.gives?.isEnd) {
          expect(server.received).toEqual(before);
          expect(["終わり", "見つからない"]).toContain(request.gives.text);
        } else {
          expect(server.received).toEqual([...before, row]);
          expect(request?.gives?.text).toBe(`a = ${table.records[row!].a}、b = ${table.records[row!].b} の行`);
        }
      }
    });
  });

  it("points in each call at the place of the stored rows only where they change", () => {
    return everyStatement(({ frames, calls }) => {
      const first = frames.indexOf(calls[0]);
      for (const [at, frame] of calls.entries()) {
        // GIVEN
        const [before, after] = [openedOf(frames[first + at - 1]), openedOf(frame)];

        // THEN
        expect(frame.focus.includes("rowCache")).toBe(before.rowCache.join() !== after.rowCache.join());
        expect(frame.focus.includes("buffer")).toBe(before.buffer?.join() !== after.buffer?.join());
      }
    });
  });

  it("goes through the flow of the statement around the calls, with the rules of each step", () => {
    return everyStatement(({ conditions, frames, calls }) => {
      // GIVEN
      const from = frames.indexOf(calls[0]);

      // THEN
      expect(frames.slice(0, from).map(stepOf)).toEqual(stepsBefore(conditions));
      expect(frames.slice(from + calls.length).map(stepOf)).toEqual(stepsAfter(conditions));
      expect(calls.map(({ path }) => path.map(({ step }) => step))).toEqual(
        calls.map(({ request }) => (request?.gives?.isEnd ? ["access"] : ["access", "return-row"])),
      );
    });
  });

  it("passes the steps in the order of the flow, and repeats only the access and its answer", () => {
    return everyStatement(({ frames }) => {
      // WHEN
      const passed = frames.flatMap(({ path }) => path);

      // THEN
      for (const [at, { step, answer }] of passed.slice(0, -1).entries()) {
        const { next, yes, no } = flows.statement.steps[step];
        const after = passed[at + 1].step;
        const isRepeated = ["access", "return-row"].includes(step) && ["access", "notify-end"].includes(after);
        if (!isRepeated) expect(after).toBe(answer === undefined ? next : answer === "yes" ? yes : no);
      }
      expect(flows.statement.steps[passed.at(-1)!.step].next).toBeUndefined();
    });
  });

  it("has the part of the server ask that the flow names, and gives what the operation can give", () => {
    return everyStatement(({ frames }) => {
      for (const frame of frames) {
        // GIVEN
        const { request, path } = frame;
        if (request === undefined) continue;
        const operation = operationOf(request.name);

        // THEN
        expect(request.by).toBe(actorOf(frame));
        if (operation === undefined) continue;
        if (request.gives?.isEnd) expect(operation.errors).toContain(request.gives.text);
        expect(request.gives?.text === "なし").toBe(operation.gives === "なし");
        expect(request.takes === "なし").toBe(operation.takes === "なし");
      }
    });
  });

  it("starts the transaction at the first read and commits it at the end of the statement", () => {
    return everyStatement(({ conditions: { isLocking }, frames, calls }) => {
      // GIVEN
      const first = frames.indexOf(calls[0]);
      const commit = frames.findIndex(({ path }) => path.some(({ step }) => step === "commit"));

      // THEN
      let read: number[] = [];
      for (const [at, frame] of frames.entries()) {
        read = [...new Set([...read, ...(frame.read ?? [])])];
        const isOpen = at >= first && at < commit;
        expect(frame.server.transaction).toEqual({
          state: at < first ? "未開始" : isOpen ? "進行中" : "コミット済み",
          hasReadView: isOpen && !isLocking,
          locks: isOpen && isLocking ? read : [],
        });
      }
    });
  });

  it("keeps in the opened table only what the server has handed and the rows left over", () => {
    return everyStatement(({ conditions, table, frames, calls }) => {
      // GIVEN
      const [first, last] = [frames.indexOf(calls[0]), frames.indexOf(calls.at(-1)!)];
      const stepAt = (step: string) => frames.findIndex(({ path }) => path.some((visit) => visit.step === step));
      const requestAt = (name: string) => frames.findIndex(({ request }) => request?.name === name);
      const [taken, returned, reset] = [
        stepAt(conditions.hasUnused ? "take" : "open"),
        stepAt("return-to-cache"),
        stepAt("reset"),
      ];
      const [condition, buffer] = [requestAt("インデックス条件を渡す"), requestAt("レコードバッファを渡す")];
      const left = callsOf(conditions, table).at(-1)!.stored;
      const end = requestAt("範囲の終わりを渡す");
      const key = conditions.isPoint ? 5 : conditions.isBackward ? 3 : 12;

      // THEN
      expect(end >= 0).toBe(!conditions.isBackward || conditions.hasCondition);
      for (const [at, { server }] of frames.entries()) {
        const isGiven = end >= 0 && at >= end && at <= last;
        expect(server.opened?.rangeEnd).toBe(isGiven ? key : undefined);
        expect(server.isInUse).toBe(at >= taken && at < returned);
        expect(server.opened !== undefined).toBe(conditions.hasUnused || at >= taken);
        expect(server.opened?.hasCondition ?? false).toBe(condition >= 0 && at >= condition && at < reset);
        expect(server.opened?.buffer !== undefined).toBe(buffer >= 0 && at >= buffer && at <= last);
        if (at < first) expect(server.opened?.rowCache ?? []).toEqual(leftOf(conditions, table));
        if (at < first) expect(server.opened?.cursor).toBeUndefined();
        if (at < first) expect(server.opened?.isOver ?? false).toBe(false);
        if (at > last) expect(server.opened?.rowCache).toEqual(hasBuffer(conditions) ? [] : left);
      }
    });
  });

  it("hands the end of the range of the statement, and says what the opened table loses as the scan ends", () => {
    return everyStatement(({ conditions, table, frames }) => {
      // GIVEN
      const frameOf = (name: string) => frames.find(({ request }) => request?.name === name);
      const { note } = frameOf("インデックスの走査を終える")!;
      const left = hasBuffer(conditions) ? callsOf(conditions, table).at(-1)!.stored.length : 0;
      const { isPoint, isBackward, hasCondition } = conditions;
      const isGiven = !isBackward || hasCondition;
      const end = isBackward ? `a = ${isPoint ? 5 : 3}、キーを含む、逆順` : `a = ${isPoint ? 5 : 12}、キーを含む、昇順`;

      // THEN
      expect(frameOf("範囲の終わりを渡す")?.request?.takes).toBe(isGiven ? end : undefined);
      expect(note.includes("レコードバッファは、開いたテーブルから外れる。")).toBe(hasBuffer(conditions));
      expect(note.includes("範囲の終わりは、開いたテーブルから外れる。")).toBe(isGiven);
      expect(note.match(/残った (\d+) 行は、返されないまま無くなる。/)?.[1]).toBe(left > 0 ? `${left}` : undefined);
    });
  });

  it("names rules of the model, each once in a step and with a title", () => {
    return everyStatement(({ frames }) => {
      for (const { rules: shown } of frames) {
        // THEN
        expect(shown.filter((ref) => !isInRules(rules, ref))).toEqual([]);
        expect(new Set(shown.map(({ rule }) => rule)).size).toBe(shown.length);
        for (const { rule } of shown) expect(ruleTitle(rule)).not.toBe("");
      }
    });
  });

  it("writes texts without a gap, and the ends of the range as the statement has them", () => {
    return everyStatement(({ conditions, frames, calls }) => {
      // GIVEN
      const [low, high] = conditions.isPoint ? [5, 5] : [3, 12];

      // THEN
      for (const { text = "", note } of frames) expect(text + note).not.toMatch(/undefined|NaN|null|。。|\[object/);
      expect(calls[0].request?.takes).toContain(`a = ${conditions.isBackward ? high : low}、`);
      for (const { note, compared } of calls)
        if (compared !== undefined) expect(note).toContain(`範囲の終わり (a = ${conditions.isBackward ? low : high})`);
    });
  });

  it("says of each returned row whether the server compared it with the end of the range, and what it found", () => {
    return everyStatement(({ conditions, calls }) => {
      // GIVEN
      const { isBackward } = conditions;
      const isLeftToEngine = engineCompares(conditions) && !isEquality(conditions) && !isBackward;
      const isByBoth = engineCompares(conditions) && isBackward;

      // THEN
      for (const { note, compared, request } of calls) {
        const givesRow = request?.gives?.isEnd === false;
        expect(note.includes("越えていない")).toBe(compared?.isOutside === false);
        expect(note.includes("次の行を要求しない")).toBe(compared?.isOutside === true);
        expect(note.includes("ストレージエンジンが比べるので")).toBe(givesRow && isLeftToEngine);
        expect(note.includes("サーバーも行を受け取るたびに比べる")).toBe(givesRow && isByBoth);
        expect(note.includes("範囲の終わりと比べない")).toBe(givesRow && compared === undefined && !isLeftToEngine);
      }
    });
  });
});

describe("the examples", () => {
  /** The rows by their keys, with the rows that each call stores. */
  const callsIn = (title: string): string[] => {
    const { conditions } = examples.find((one) => one.title === title)!;
    const keys = (rows: readonly number[]) => rows.map((at) => TABLE.records[at].a).join(" ");
    return play({ conditions, table: TABLE }).calls.map((frame) => {
      const { buffer, rowCache } = openedOf(frame);
      const row = frame.request?.gives?.isEnd ? "end" : keys(frame.server.received.slice(-1));
      return `${keys(frame.read ?? [])} | ${row} | ${keys(buffer ?? rowCache)}`;
    });
  };

  it("stores 8 rows from the fourth call after the search, some of them past the end of the range", () => {
    expect(callsIn("範囲の走査")).toEqual([
      "3 | 3 | ",
      "4 | 4 | ",
      "5 | 5 | ",
      "5 | 5 | ",
      "5 5 7 8 10 12 13 14 16 | 5 | 5 7 8 10 12 13 14 16",
      " | 5 | 7 8 10 12 13 14 16",
      " | 7 | 8 10 12 13 14 16",
      " | 8 | 10 12 13 14 16",
      " | 10 | 12 13 14 16",
      " | 12 | 13 14 16",
      " | 13 | 14 16",
    ]);
  });

  it("stores from the search for the equal key, and reads the record without the key again", () => {
    expect(callsIn("1 点の範囲")).toEqual(["5 5 5 5 7 | 5 | 5 5 5", " | 5 | 5 5", " | 5 | 5", " | 5 | ", "7 | end | "]);
  });

  it("stops at the first record past the end with an index condition", () => {
    expect(callsIn("インデックス条件を渡す")).toEqual([
      "3 | 3 | ",
      "4 | 4 | ",
      "5 5 | 5 | ",
      "5 | 5 | ",
      "5 7 8 10 12 13 | 5 | 7 10 12",
      " | 7 | 10 12",
      " | 10 | 12",
      " | 12 | ",
      "14 | end | ",
    ]);
  });

  it("fills the record buffer from the search, and ends without the B+Tree", () => {
    expect(callsIn("レコードバッファを渡す")).toEqual([
      "3 4 5 5 5 5 | 3 | 4 5 5 5 5",
      " | 4 | 5 5 5 5",
      " | 5 | 5 5 5",
      " | 5 | 5 5",
      " | 5 | 5",
      " | 5 | ",
      "7 8 10 12 13 | 7 | 8 10 12",
      " | 8 | 10 12",
      " | 10 | 12",
      " | 12 | ",
      " | end | ",
    ]);
  });

  it("stores rows past the end in the record buffer from the upper end", () => {
    expect(callsIn("逆順でレコードバッファを渡す")).toEqual([
      "12 10 8 7 5 5 | 12 | 10 8 7 5 5",
      " | 10 | 8 7 5 5",
      " | 8 | 7 5 5",
      " | 7 | 5 5",
      " | 5 | 5",
      " | 5 | ",
      "5 5 4 3 2 1 | 5 | 5 4 3 2 1",
      " | 5 | 4 3 2 1",
      " | 4 | 3 2 1",
      " | 3 | 2 1",
      " | 2 | 1",
    ]);
  });

  it("stops at the first record past the lower end from the upper end with an index condition", () => {
    expect(callsIn("逆順でインデックス条件を渡す")).toEqual([
      "12 | 12 | ",
      "10 | 10 | ",
      "8 7 | 7 | ",
      "5 | 5 | ",
      "5 5 5 4 3 2 | 5 | 5 4 3",
      " | 5 | 4 3",
      " | 4 | 3",
      " | 3 | ",
      "1 | end | ",
    ]);
  });

  it("reads one record in each call of a locking read", () => {
    expect(callsIn("ロック読み取り")).toEqual([3, 4, 5, 5, 5, 5, 7, 8, 10, 12, 13].map((key) => `${key} | ${key} | `));
  });

  it("discards at the search what the statement before left", () => {
    // WHEN
    const { conditions } = examples.find(({ title }) => title.startsWith("テーブルキャッシュ"))!;
    const { frames, calls } = play({ conditions, table: TABLE });
    const before = frames[frames.indexOf(calls[0]) - 1];

    // THEN
    expect(openedOf(before).rowCache.map((at) => TABLE.records[at].a)).toEqual([14, 16]);
    expect(openedOf(calls[0]).rowCache).toEqual([]);
  });

  const READ = "operations/rows.次の行を読む";
  const RETURNED = ["convert-row/rows.走査と検索"];
  const rulesInCalls = (conditions: Conditions) => play({ conditions, table: TABLE }).calls.map(rulesIn);
  const sorted = (...list: string[]) => list.toSorted();

  it("shows the rules of the first example in the order of its calls", () => {
    // GIVEN
    const move = [READ, "move-without-limit", "who-checks-range-end/otherwise", ...RETURNED];
    const stored = sorted(...move, "return-stored-row", "prefetch-rows");

    // THEN
    expect(rulesInCalls(plain)).toEqual([
      sorted(
        "operations/rows.キーで探す",
        "search-by-key-and-move",
        "search-mode/rows.以上",
        "start-transaction",
        "consistent-read",
        "who-checks-range-end/otherwise",
        ...RETURNED,
      ),
      sorted(...move),
      sorted(...move),
      sorted(...move),
      sorted(
        ...move,
        "prefetch-rows",
        "fill-target/rows.2",
        "cache-fill-start/rows.2",
        "first-row/rows.1",
        "fill-until-full",
        "stop-filling/otherwise",
        "cache-ignores-range-end",
        "cursor-after-fill",
      ),
      ...Array.from({ length: 6 }, () => stored),
    ]);
  });

  it("shows the rules of the scan of one point", () => {
    // GIVEN
    const same = ["operations/rows.同じキーの次の行を読む", "search-mode/rows.一致", "who-checks-range-end/cases.1"];
    const stored = sorted(...same, ...RETURNED, "return-stored-row", "prefetch-rows");

    // THEN
    expect(rulesInCalls(conditionsWith({ isPoint: true }))).toEqual([
      sorted(
        "operations/rows.キーで探す",
        "search-by-key-and-move",
        "search-mode/rows.一致",
        "start-transaction",
        "consistent-read",
        "prefetch-rows",
        "fill-target/rows.2",
        "cache-fill-start/rows.1",
        "first-row/rows.1",
        "fill-until-full",
        "stop-filling/cases.2",
        "stopped-call-result/rows.1",
        "cursor-before-unmatched",
        "who-checks-range-end/otherwise",
        ...RETURNED,
      ),
      stored,
      stored,
      stored,
      sorted(...same, "stop-filling/cases.2", "stopped-call-result/rows.2", "cursor-before-unmatched"),
    ]);
  });

  it("shows the rules of the end of the range with an index condition", () => {
    // WHEN
    const shown = rulesInCalls(conditionsWith({ hasCondition: true }));

    // THEN
    const engine = "who-checks-range-end/cases.2";
    expect(shown[1]).toEqual(sorted(READ, "move-without-limit", engine, ...RETURNED));
    expect(shown[4]).toEqual(
      sorted(
        READ,
        "move-without-limit",
        "prefetch-rows",
        "fill-target/rows.2",
        "cache-fill-start/rows.2",
        "first-row/rows.2",
        "fill-until-full",
        "stop-filling/cases.3",
        "stopped-call-result/rows.1",
        "cursor-after-fill",
        engine,
        "range-end-by-engine-condition/rows.1",
        ...RETURNED,
      ),
    );
    expect(shown[5]).toEqual(sorted(READ, "move-without-limit", "return-stored-row", "prefetch-rows", ...RETURNED));
    expect(shown.at(-1)).toEqual(
      sorted(
        READ,
        "stop-filling/cases.3",
        "stopped-call-result/rows.2",
        "cursor-after-fill",
        engine,
        "range-end-by-engine-condition/rows.2",
      ),
    );
  });

  it("shows the rules of the record buffer, and of its end", () => {
    // WHEN
    const shown = rulesInCalls(conditionsWith({ wantsBuffer: true }));

    // THEN
    const filling = ["prefetch-rows", "fill-target/rows.1", "first-row/rows.1", "fill-until-full", ...RETURNED];
    expect(shown[0]).toEqual(
      sorted(
        "operations/rows.キーで探す",
        "search-by-key-and-move",
        "search-mode/rows.以上",
        "start-transaction",
        "consistent-read",
        ...filling,
        "buffer-fill-start",
        "stop-filling/otherwise",
        "cursor-after-fill",
        "who-checks-range-end/cases.3",
      ),
    );
    expect(shown[6]).toEqual(
      sorted(
        READ,
        "move-without-limit",
        ...filling,
        "stop-filling/cases.3",
        "stopped-call-result/rows.1",
        "forget-cursor",
        "who-checks-range-end/cases.3",
        "range-end-by-engine-buffer/rows.2",
      ),
    );
    expect(shown.at(-1)).toEqual(sorted(READ, "range-end-by-engine-buffer/rows.2", "forget-cursor"));
  });

  it("shows that the server compares from the upper end, also with a record buffer", () => {
    // WHEN
    const shown = rulesInCalls(conditionsWith({ isBackward: true, wantsBuffer: true }));

    // THEN
    expect(shown.every((list) => list.includes("who-checks-range-end/otherwise"))).toBe(true);
    expect(shown[0]).toContain("search-mode/rows.前方が一致する最後かその前");
    expect(shown[1]).toEqual(
      sorted(
        "operations/rows.前の行を読む",
        "move-without-limit",
        "return-stored-row",
        "prefetch-rows",
        "server-does-not-read-buffer",
        "who-checks-range-end/otherwise",
        ...RETURNED,
      ),
    );
  });

  it("shows the rules of the end of the range from the upper end with an index condition", () => {
    // GIVEN
    const move = "operations/rows.前の行を読む";
    const engine = "who-checks-range-end/cases.2";
    const both = "who-checks-range-end/notes.2";
    const ended = ["stop-filling/cases.3", "stopped-call-result/rows.2", "cursor-after-fill"];

    // WHEN
    const shown = rulesInCalls(conditionsWith({ isBackward: true, hasCondition: true }));
    const point = rulesInCalls(conditionsWith({ isBackward: true, hasCondition: true, isPoint: true }));

    // THEN
    expect(shown[1]).toEqual(sorted(move, "move-without-limit", both, ...RETURNED));
    expect(shown[4]).toEqual(expect.arrayContaining([both, "range-end-by-engine-condition/rows.1"]));
    expect(shown[5]).toEqual(
      sorted(move, "move-without-limit", "return-stored-row", "prefetch-rows", both, ...RETURNED),
    );
    expect(shown.at(-1)).toEqual(sorted(move, ...ended, engine, "range-end-by-engine-condition/rows.2"));
    expect(point.at(-1)).toEqual(
      sorted(move, "backward-point-range/otherwise", engine, "range-end-by-engine-condition/rows.2"),
    );
  });

  it("ends without the B+Tree in both directions with an index condition and a record buffer", () => {
    for (const isBackward of [false, true]) {
      // GIVEN
      const conditions = conditionsWith({ isBackward, hasCondition: true, wantsBuffer: true });

      // WHEN
      const { calls } = play({ conditions, table: TABLE });
      const shown = calls.map(rulesIn);

      // THEN
      const stopped = shown.filter((list) => list.includes("range-end-by-engine-condition/rows.1"));
      expect(stopped).toHaveLength(1);
      expect(stopped[0]).toContain("cursor-after-fill/notes.4");
      expect(shown.at(-1)).toEqual(
        sorted(
          `operations/rows.${isBackward ? "前" : "次"}の行を読む`,
          "range-end-by-engine-condition/notes.1",
          "cursor-after-fill/notes.4",
        ),
      );
      expect(shown.flat().filter((one) => one.startsWith("range-end-by-engine-buffer"))).toEqual([]);
      expect(calls.at(-1)?.read).toEqual([]);
      expect(calls.at(-1)?.request?.gives?.isEnd).toBe(true);
      expect(openedOf(calls.at(-1)!).cursor).toBeDefined();
      expect(calls.at(-1)?.focus).toEqual(["rangeEnd"]);
    }
  });

  it("shows no rule of the prefetch but that a locking read has none", () => {
    // WHEN
    const shown = rulesInCalls(conditionsWith({ isLocking: true }));

    // THEN
    const move = sorted(
      READ,
      "move-without-limit",
      "locking-read",
      "prefetch-reads",
      "who-checks-range-end/otherwise",
      ...RETURNED,
    );
    expect(shown.slice(1)).toEqual(Array.from({ length: 10 }, () => move));
  });

  it("writes the statement that the conditions make", () => {
    expect(sqlOf(plain)).toBe("SELECT * FROM t WHERE a >= 3 AND a <= 12");
    expect(sqlOf(conditionsWith({ isPoint: true, isBackward: true, isLocking: true }))).toBe(
      "SELECT * FROM t WHERE a = 5 ORDER BY b DESC FOR UPDATE",
    );
    expect(sqlOf(conditionsWith({ hasCondition: true }))).toBe(
      "SELECT * FROM t WHERE a >= 3 AND a <= 12 AND b % 2 = 0",
    );
    expect(sqlOf(conditionsWith({ isBackward: true }))).toBe(
      "SELECT * FROM t WHERE a >= 3 AND a <= 12 ORDER BY a DESC, b DESC",
    );
  });
});
