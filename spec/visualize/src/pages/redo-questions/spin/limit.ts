import { places } from "../places";

/** What the limit of the spins is calculated from. The low mark is in % of one core, the high mark in % of all cores. */
export type Settings = { spins: number; low: number; high: number; cores: number };

function defaultOf(subject: string): number {
  const quantity = places.rules.ruleOf("spin-limit")?.quantities?.find((one) => one.subject === subject);
  if (typeof quantity?.value !== "number") throw new Error(`no quantity: ${subject}`);
  return quantity.value;
}

// The examples of the rule take a server with 16 cores
export const settings: Settings = {
  spins: defaultOf("スピンの回数の設定の既定"),
  low: defaultOf("下限の既定"),
  high: defaultOf("上限の既定"),
  cores: 16,
};

/** The limit of the spins at a usage of the CPU in % of all cores. */
export function limitOf(usage: number, { spins, low, high, cores }: Settings = settings): number {
  if (usage * cores < low || usage >= high) return 0;
  const half = high / 2;
  if (usage >= half) return spins;
  return spins + (spins * 9 * (half - usage)) / half;
}

/** The usages in % of all cores at which the limit changes its course. */
export function marksOf({ low, high, cores }: Settings = settings): { low: number; half: number; high: number } {
  return { low: low / cores, half: high / 2, high };
}
