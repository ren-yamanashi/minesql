import { visits } from "../../operate/simulate/trace";
import { type Name, NAMES } from "../scale";
import type { Trace, Walk } from "./trace";

/** One transaction that waited when the snapshot was taken. */
export type Node = { name: Name; target: Name; reservation: number };

/** Takes what every waiting transaction waits for, in the order of the names. */
export const takeSnapshot = (trace: Trace): Node[] =>
  NAMES.flatMap((name) => {
    const wait = trace.server.transactions[name]?.wait;
    return wait === undefined ? [] : [{ name, target: wait.target, reservation: wait.reservation }];
  });

/** The transactions of the snapshot that wait for the transaction directly. */
export const waitersOf = (nodes: readonly Node[], name: Name): Name[] =>
  nodes.filter(({ target }) => target === name).map((node) => node.name);

/** The cycle that goes through the transaction, in the order of the waits. */
function around(nodes: readonly Node[], start: Name): Name[] {
  const cycle: Name[] = [];
  let name = start;
  do {
    cycle.push(name);
    name = nodes.find((node) => node.name === name)!.target;
  } while (name !== start);
  return cycle;
}

/** The cycle from the one that the last to begin waiting waits for, which is the order that chooses the victim. */
function inOrderOfVictim(nodes: readonly Node[], start: Name): Name[] {
  const members = around(nodes, start).map((name) => nodes.find((node) => node.name === name)!);
  const last = members.reduce((one, other) => (one.reservation > other.reservation ? one : other));
  return around(nodes, last.target);
}

/** Walks the graph of the waits by the flow of the model, and gives the cycles. */
export function findCycles(trace: Trace, nodes: readonly Node[]): { cycles: Name[][]; walk: Walk } {
  const colors: Partial<Record<Name, number>> = {};
  const cycles: Name[][] = [];
  const uncolored = (): Node | undefined => nodes.find(({ name }) => colors[name] === undefined);
  let color = 0;
  let cycle: Name[] | undefined;
  for (let start = uncolored(); start !== undefined; start = uncolored()) {
    color += 1;
    colors[start.name] = color;
    let at: Node = start;
    for (;;) {
      const next = nodes.find(({ name }) => name === at.target);
      const steps = at === start ? ["pick", "follow"] : ["follow"];
      const reached = next === undefined ? undefined : colors[next.name];
      if (next !== undefined && reached === undefined) {
        colors[next.name] = color;
        trace.show({
          path: visits("find-cycle", ...steps, "is-current-color:no", "is-end:no"),
          text: `${at.name} から ${next.name} へ、待ちのグラフの辺を辿る`,
          note: `${next.name} に、色 ${color} を付ける`,
          rules: [{ rule: "one-outgoing-edge" }],
          focus: { names: [at.name, next.name] },
          walk: { colors: { ...colors }, cycle },
        });
        at = next;
        continue;
      }
      const isLeft = uncolored() === undefined ? "is-left:no" : "is-left:yes";
      if (next !== undefined && reached === color) {
        cycle = inOrderOfVictim(nodes, next.name);
        cycles.push(cycle);
        trace.show({
          path: visits("find-cycle", ...steps, "is-current-color:yes", "candidate", isLeft),
          text: `${at.name} から ${next.name} へ辿ると、今の色の節点に戻る`,
          note: `${cycle.join("、")} を、輪の候補とする`,
          rules: [{ rule: "one-outgoing-edge" }],
          focus: { names: cycle },
          walk: { colors: { ...colors }, cycle },
        });
        break;
      }
      trace.show({
        path: visits("find-cycle", ...steps, "is-current-color:no", "is-end:yes", "end-walk", isLeft),
        text:
          next === undefined
            ? `${at.name} から出る辺は無いので、辿りを終える`
            : `${at.name} から ${next.name} へ辿ると、前の色の節点に達するので、辿りを終える`,
        note: next === undefined ? `待ちの相手の ${at.target} は、スナップショットにいない` : undefined,
        rules: [{ rule: next === undefined ? "no-edge-outside-snapshot" : "one-outgoing-edge" }],
        focus: { names: next === undefined ? [at.name] : [at.name, next.name] },
        walk: { colors: { ...colors }, cycle },
      });
      break;
    }
  }
  return { cycles, walk: { colors } };
}
