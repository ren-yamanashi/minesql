import type { RuleRef } from "../../operate/model-text";
import { visits } from "../../operate/simulate/trace";
import { type Name, NAMES, WAIT_LIMIT } from "../scale";
import { sumOf } from "../server";
import { undoAll } from "./finish";
import { cancelWait, grantOn } from "./grant";
import { findCycles, type Node, takeSnapshot, waitersOf } from "./snapshot";
import type { Trace } from "./trace";

const waitedFor = (trace: Trace, name: Name): number =>
  trace.server.clock - (trace.server.transactions[name]?.wait?.since ?? trace.server.clock);

/** Cuts the waits that are over the limit, from the one that began first. Says whether there was one. */
function cutLongWaits(trace: Trace): boolean {
  let hasCut = false;
  for (;;) {
    // A grant after a cut can end another wait, so the waits are looked at again every time
    const over = NAMES.filter((name) => waitedFor(trace, name) > WAIT_LIMIT);
    const [name] = over.toSorted((one, other) => trace.of(one).wait!.reservation - trace.of(other).wait!.reservation);
    if (name === undefined) return hasCut;
    const seconds = waitedFor(trace, name);
    const key = cancelWait(trace, name);
    trace.set(name, { paused: undefined, isChecking: false });
    trace.show({
      path: hasCut ? [] : visits("wait-and-detect", "is-over-limit:yes", "cut"),
      text: `${name} の待ちを打ち切る`,
      note: `${seconds} 秒待ち、上限の ${WAIT_LIMIT} 秒を越えた。${name} はステートメントだけを戻し、付与済みの行ロックを持ち続ける`,
      rules: [
        { rule: "lock-config", part: "rows.1" },
        { rule: "cancel-waiting" },
        { rule: "wait-error" },
        { rule: "timeout-rollback", part: "otherwise" },
      ],
      focus: { keys: [key], names: [name] },
    });
    hasCut = true;
    grantOn(trace, key, name, "grant-on-cancel");
  }
}

type Initial = { weights: Map<Name, number>; hasLong: boolean; hasShort: boolean };

/** What every transaction of the snapshot weighs before the ones that wait for it are added. */
function initialWeights(nodes: readonly Node[], total: number): Initial {
  const n = nodes.length;
  const boost = Math.min(n, Math.floor(1e9 / n));
  const isLong = ({ reservation }: Node): boolean => reservation + 2 * n < total;
  return {
    weights: new Map(nodes.map((node) => [node.name, isLong(node) ? boost : 1])),
    hasLong: nodes.some(isLong),
    hasShort: !nodes.every(isLong),
  };
}

const weightsText = (names: readonly Name[], weights: ReadonlyMap<Name, number>): string =>
  names.map((name) => `${name} = ${weights.get(name)}`).join("、");

function publish(trace: Trace, names: readonly Name[], weights: ReadonlyMap<Name, number>): void {
  for (const name of names) trace.set(name, { weight: weights.get(name) });
}

/** Adds up the weights from the leaves, and publishes the ones outside of the cycles. */
function publishWeights(trace: Trace, nodes: readonly Node[], cycles: readonly Name[][], total: number) {
  const { weights, hasLong, hasShort } = initialWeights(nodes, total);
  const inCycle = new Set(cycles.flat());
  const sum = (name: Name): number => {
    const own = weights.get(name)!;
    const waiters = waitersOf(nodes, name).filter((waiter) => !inCycle.has(waiter));
    return waiters.reduce((all, waiter) => all + sum(waiter), own);
  };
  const sums = new Map(nodes.map(({ name }) => [name, sum(name)]));
  const outside = nodes.map(({ name }) => name).filter((name) => !inCycle.has(name));
  publish(trace, outside, sums);
  const rules: RuleRef[] = [
    { rule: "weight" },
    ...(hasLong
      ? [{ rule: "initial-weight", part: "cases.1" }, { rule: "long-waiting" }, { rule: "boost-value" }]
      : []),
    ...(hasShort ? [{ rule: "initial-weight", part: "otherwise" }] : []),
    ...(outside.length === 0 ? [] : [{ rule: "publish-weight" }]),
    ...(cycles.length === 0 ? [] : [{ rule: "cycle-weight-unpublished" }]),
  ];
  const held = cycles.length === 0 ? "" : `${[...inCycle].join("、")} は輪に入っているので、まだ公開しない`;
  const published = outside.length === 0 ? "" : `公開する重みは、${weightsText(outside, sums)}`;
  trace.show({
    text: "重みを、待ちのグラフの葉から順に足し上げる",
    note: [published, held].filter((text) => text !== "").join("。"),
    rules,
    focus: { names: outside },
  });
  return sums;
}

/** Chooses the lightest transaction of the cycle, and publishes the weights of the others. */
function resolve(trace: Trace, cycle: readonly Name[], sums: ReadonlyMap<Name, number>): Name {
  trace.show({
    path: visits("wait-and-detect", "has-cycle:yes"),
    note: `${cycle.join("、")} は、スナップショットを取ったときの待ちスロットにいて、まだロックを待っている`,
    rules: [{ rule: "confirm-candidate", part: "rows.1" }, { rule: "same-slot" }],
    focus: { names: cycle },
    walk: { colors: {}, cycle },
  });
  const least = Math.min(...cycle.map((name) => sumOf(trace.server, name)));
  const lightest = cycle.filter((name) => sumOf(trace.server, name) === least);
  const victim = lightest.at(-1)!;
  const tie = lightest.length === 1 ? "" : `。和が同じなので、並びで後ろの ${victim} を選ぶ`;
  trace.show({
    path: visits("wait-and-detect", "mark-victim"),
    text: `${victim} を犠牲者に選び、戻す印を付ける`,
    note: `和は、輪の並びの順に ${cycle.map((name) => `${name} = ${sumOf(trace.server, name)}`).join("、")}${tie}`,
    rules: [{ rule: "victim" }],
    focus: { names: [victim] },
    walk: { colors: {}, cycle },
  });
  const at = cycle.indexOf(victim);
  const path = [...cycle.slice(at + 1), ...cycle.slice(0, at)];
  const weights = new Map<Name, number>([[victim, 0]]);
  let before = 0;
  for (const name of path) {
    before += sums.get(name)!;
    weights.set(name, before);
  }
  publish(trace, cycle, weights);
  trace.show({
    text: "輪の中の重みを足し上げ直して、公開する",
    note: `犠牲者の ${victim} を 0 とし、${path.join("、")} の順に足し上げる。${weightsText(path, weights)}`,
    rules: [{ rule: "victim-weight" }, { rule: "publish-weight" }],
    focus: { names: cycle },
    walk: { colors: {}, cycle },
  });
  const key = cancelWait(trace, victim);
  trace.show({
    text: `${victim} の待っている行ロックを、待機キューから外す`,
    rules: [{ rule: "cancel-waiting" }],
    focus: { keys: [key], names: [victim] },
  });
  grantOn(trace, key, victim, "grant-on-cancel");
  return victim;
}

/** Has the background thread go round once, one second after the last time. */
export function goRound(trace: Trace): void {
  trace.server = { ...trace.server, clock: trace.server.clock + 1 };
  const hasCut = cutLongWaits(trace);
  const nodes = takeSnapshot(trace);
  const total = trace.server.reservations;
  trace.show({
    path: hasCut ? visits("wait-and-detect", "snapshot") : visits("wait-and-detect", "is-over-limit:no", "snapshot"),
    text: "待っているトランザクションのスナップショットを取る",
    note:
      nodes.length === 0
        ? "待っているトランザクションは無い"
        : nodes.map(({ name, target }) => `${name} は ${target} を待つ`).join("、"),
    rules: [{ rule: "thread-interval" }, { rule: "round-order" }],
    focus: { names: nodes.map(({ name }) => name) },
  });
  const { cycles, walk } = findCycles(trace, nodes);
  const sums = nodes.length === 0 ? new Map<Name, number>() : publishWeights(trace, nodes, cycles, total);
  if (cycles.length === 0) {
    trace.show({ path: visits("wait-and-detect", "has-cycle:no"), note: "デッドロックは無い", walk });
    trace.end(hasCut ? "上限を越えた待ちを打ち切った" : "待ちは残り、重みだけが新しくなった");
    return;
  }
  const victims = cycles.map((cycle) => resolve(trace, cycle, sums));
  for (const victim of victims) undoAll(trace, victim, [{ rule: "wait-error" }, { rule: "victim-rollback" }]);
  trace.end(`${victims.join("、")} を犠牲者にして、トランザクション全体を戻した`);
}
