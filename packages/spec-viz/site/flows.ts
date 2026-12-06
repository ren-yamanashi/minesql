import type { FlowArrow, FlowGroup, FlowStep } from "../extract/process-flows.ts";

/** A flowchart of the page's 処理の流れ as the page draws it. */
export interface PageFlow {
  id: string;
  /** Empty when the page shows no title above the flowchart. */
  title: string;
  source: string;
  vertices: FlowStep[];
  arrows: FlowArrow[];
}

/** The flowcharts of a page, or of a part of the storage engine (`part`). */
export interface PageFlowGroup {
  part?: string;
  flows: PageFlow[];
}

/** The titles of the page's flowcharts as the specification gives them (the subsection's heading), keyed by id. */
export function generatedFlowTitles(groups: FlowGroup[]): Record<string, string> {
  return Object.fromEntries(groups.flatMap((group) => group.flows).map((flow) => [flow.id, flow.heading ?? ""]));
}

/**
 * The page's flowcharts with the titles of the page's texts, without the groups that have no flowchart to draw.
 * Throws, listing every mismatch, when the texts lack a flowchart of the specification or have one it does not have.
 */
export function pageFlows(
  groups: FlowGroup[],
  titles: Record<string, string> | undefined,
  where: string,
): PageFlowGroup[] {
  const ids = groups.flatMap((group) => group.flows.map((flow) => flow.id));
  const specified = [...ids, ...groups.flatMap((group) => group.unread.map((flow) => flow.id))];
  const written = Object.keys(titles ?? {});
  const errors = [
    ...ids.filter((id) => !written.includes(id)).map((id) => `${where} flows: no title for ${id}`),
    ...written.filter((id) => !specified.includes(id)).map((id) => `${where} flows: ${id} is not in the specification`),
  ];
  if (errors.length > 0) throw new Error(`the texts do not match the specification:\n${errors.join("\n")}`);
  return groups
    .filter((group) => group.flows.length > 0)
    .map((group) => ({
      ...(group.part === undefined ? {} : { part: group.part }),
      flows: group.flows.map(({ heading: _heading, ...flow }) => ({ ...flow, title: titles?.[flow.id] ?? "" })),
    }));
}
