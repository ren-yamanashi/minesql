import { type Name, NAMES } from "../scale";

// What one round finds in the transactions that wait: the weights, the cycles and the victims, by the rules.

/** Who the transaction waits for, the number that it got in its slot, and the sum by which a victim is chosen. */
export type Waiting = { target: Name; number: number; sum: number };
export type Waits = ReadonlyMap<Name, Waiting>;

/** Those of the transactions that wait which come back to themselves, each cycle once. */
export function cyclesOf(waits: ReadonlyMap<Name, { target: Name }>): Name[][] {
  const cycles = NAMES.map((start) => {
    const cycle: Name[] = [];
    for (let at: Name | undefined = start; at !== undefined; at = waits.get(at)?.target) {
      if (cycle.includes(at)) return at === start ? cycle : [];
      cycle.push(at);
    }
    return [];
  });
  const isFirst = (start: Name, cycle: Name[]): boolean =>
    cycle.every((name) => NAMES.indexOf(name) >= NAMES.indexOf(start));
  return cycles.filter((cycle) => cycle.length > 0 && isFirst(cycle[0], cycle));
}

/** By `initial-weight`, `long-waiting` and `boost-value`. */
function initialOf({ number }: Waiting, count: number, entered: number): number {
  return number + 2 * count < entered ? Math.min(count, Math.floor(10 ** 9 / count)) : 1;
}

/** By `weight`: what the transaction and everyone who waits behind it start with, without those of the cycles. */
function weightOf(waits: Waits, entered: number, inCycle: readonly Name[], name: Name): number {
  const behind = [...waits].filter(([one, { target }]) => target === name && !inCycle.includes(one));
  return behind.reduce(
    (sum, [one]) => sum + weightOf(waits, entered, inCycle, one),
    initialOf(waits.get(name)!, waits.size, entered),
  );
}

/** By `victim`: the least sum, and of equal ones the last from the target of whoever began to wait last. */
function victimOf(waits: Waits, cycle: readonly Name[]): Name {
  const last = cycle.reduce((one, other) => (waits.get(one)!.number > waits.get(other)!.number ? one : other));
  const first = cycle.indexOf(waits.get(last)!.target);
  const order = [...cycle.slice(first), ...cycle.slice(0, first)];
  const least = Math.min(...order.map((name) => waits.get(name)!.sum));
  return order.filter((name) => waits.get(name)!.sum === least).at(-1)!;
}

/** The weights that the round publishes, and the victims in the order of the cycles. */
export function roundOf(waits: Waits, entered: number): { weights: Map<Name, number>; victims: Name[] } {
  const cycles = cyclesOf(waits);
  const inCycle = cycles.flat();
  const weights = new Map([...waits.keys()].map((name) => [name, weightOf(waits, entered, inCycle, name)]));
  const victims = cycles.map((cycle) => victimOf(waits, cycle));
  // By `victim-weight`, the victim counts for nothing, and the rest is added up again from its target
  for (const victim of victims) {
    let sum = 0;
    for (let name = waits.get(victim)!.target; name !== victim; name = waits.get(name)!.target) {
      sum += weights.get(name)!;
      weights.set(name, sum);
    }
    weights.set(victim, 0);
  }
  return { weights, victims };
}
