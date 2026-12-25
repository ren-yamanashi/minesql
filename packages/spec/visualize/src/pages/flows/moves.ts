import { splitTarget, stepOfPart, type Model } from "./types";

/**
 * A way to go from a step of one flow to another flow.
 * "detail": the other flow tells the step in detail. "uses": the step carries out the other flow, or its step `toStep`.
 */
export type Move = { from: string; step: string; to: string; toStep?: string; kind: "detail" | "uses" };

function detailMoves(model: Model): Move[] {
  return Object.entries(model.flows).flatMap(([to, flow]) =>
    (flow.links ?? []).flatMap((link): Move[] => {
      const { kind, key } = splitTarget(link.to);
      const step = stepOfPart(link.part);
      if (link.as !== "refines" || kind !== "flows" || step === undefined) return [];
      return [{ from: key, step, to, kind: "detail" }];
    }),
  );
}

function useMoves(model: Model): Move[] {
  return Object.entries(model.flows).flatMap(([from, flow]) =>
    Object.entries(flow.steps).flatMap(([step, { links = [] }]) =>
      links.flatMap((link): Move[] => {
        const { kind, key } = splitTarget(link.to);
        if (link.as !== "uses" || kind !== "flows") return [];
        return [{ from, step, to: key, toStep: stepOfPart(link.part), kind: "uses" }];
      }),
    ),
  );
}

export const movesOf = (model: Model): Move[] => [...detailMoves(model), ...useMoves(model)];

export type FlowLink = { from: string; to: string; kind: Move["kind"]; steps: string[] };

/** The moves between the same two flows of the same kind, as one link that lists the steps. */
export function flowLinks(moves: Move[]): FlowLink[] {
  const links = new Map<string, FlowLink>();
  for (const { from, to, kind, step } of moves) {
    const key = `${from}>${to}>${kind}`;
    const link = links.get(key) ?? { from, to, kind, steps: [] };
    links.set(key, { ...link, steps: [...new Set([...link.steps, step])] });
  }
  return [...links.values()];
}

export type MatrixCell = { flow: string; via: "own" | Move["kind"] };
export type MatrixRow = { responsibility: string; label: string; cells: Record<string, MatrixCell[]> };
export type Matrix = { focuses: string[]; rows: MatrixRow[] };

/**
 * Behaviors by focus. A behavior is a responsibility that names flows, and its row holds those flows
 * and the ones they move to directly.
 */
export function matrixOf(model: Model): Matrix {
  const links = flowLinks(movesOf(model));
  const rows = Object.entries(model.responsibilities).flatMap(([id, item]): MatrixRow[] => {
    const own = (item.links ?? [])
      .map((link) => splitTarget(link.to))
      .filter(({ kind }) => kind === "flows")
      .map(({ key }) => key);
    if (own.length === 0) return [];
    const reached = links.filter((link) => own.includes(link.from) && !own.includes(link.to));
    const entries: MatrixCell[] = [
      ...own.map((flow): MatrixCell => ({ flow, via: "own" })),
      ...reached.map((link): MatrixCell => ({ flow: link.to, via: link.kind })),
    ];
    const cells = Object.groupBy(entries, ({ flow }) => model.flows[flow].of) as Record<string, MatrixCell[]>;
    return [{ responsibility: id, label: item.name ?? item.text, cells }];
  });
  const used = new Set(Object.values(model.flows).map((flow) => flow.of));
  return { focuses: Object.keys(model.elements).filter((id) => used.has(id)), rows };
}
