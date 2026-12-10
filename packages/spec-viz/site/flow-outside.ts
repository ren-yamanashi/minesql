import { fadedBoxes, type FlowOwner } from "../extract/faded-boxes.ts";
import { parseDrawnFlowchart } from "../extract/flowchart.ts";
import type { FlowGroup } from "../extract/process-flows.ts";

/**
 * The flow groups with the boxes and the frames of the specification's flowcharts that `flowOutside` names drawn
 * faded: keyed by the flowchart's id, each box or frame by its id with its value, as `outside` of a flowchart of
 * models/ names them (see faded-boxes.ts; `owner` is the page). Throws, listing every mismatch: a flowchart the groups
 * do not have, and a box or a frame that cannot be drawn faded.
 */
export async function withFlowOutside(
  groups: FlowGroup[],
  flowOutside: Record<string, Record<string, string>> | undefined,
  where: string,
  owner: FlowOwner,
): Promise<FlowGroup[]> {
  if (flowOutside === undefined) return groups;
  const errors = Object.keys(flowOutside)
    .filter((id) => !groups.some((group) => group.flows.some((flow) => flow.id === id)))
    .map((id) => `${where} flowOutside: ${id} is not a flowchart of the specification on the page`);
  const faded = await Promise.all(
    groups.map(async (group) => ({
      ...group,
      flows: await Promise.all(
        group.flows.map(async (flow) => {
          const outside = flowOutside[flow.id];
          if (outside === undefined) return flow;
          const { flowchart } = await parseDrawnFlowchart(flow.source);
          const found = fadedBoxes(flowchart, outside, owner);
          errors.push(...found.errors.map((error) => `${where} flowOutside ${flow.id}: ${error}`));
          return { ...flow, faded: found.boxes };
        }),
      ),
    })),
  );
  if (errors.length > 0) throw new Error(`the texts do not match the specification:\n${errors.join("\n")}`);
  return faded;
}
