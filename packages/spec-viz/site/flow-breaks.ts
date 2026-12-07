import type { FlowGroup } from "../extract/process-flows.ts";

const shapeOpenings = ["[[", "[(", "([", "((", "{{", "[", "(", "{", ">"].map((opening) =>
  opening.replaceAll(/[[\](){}]/g, "\\$&"),
);

const escaped = (text: string) => text.replaceAll(/[.*+?^${}()|[\]\\]/g, "\\$&");

/** The quoted labels the source gives the box, each with where its text starts and ends in the source. */
function labelsOf(source: string, box: string): { text: string; start: number; end: number }[] {
  const pattern = new RegExp(`(?<![\\w-])${escaped(box)}\\s*(?:${shapeOpenings.join("|")})\\s*"([^"]*)"`, "g");
  return [...source.matchAll(pattern)].map((match) => {
    const text = match[1] ?? "";
    const end = match.index + match[0].length - 1;
    return { text, start: end - text.length, end };
  });
}

/**
 * The flow groups with the labels of the boxes of the specification's flowcharts broken where `breaks` says: a box's
 * label as the source writes it, with `\n` where the page breaks its line (drawn as `<br/>`) in place of the source's
 * own line breaks. Throws, listing every mismatch: a flowchart the groups do not have, a box its source does not label
 * once, and a label whose words are not the box's.
 */
export function withBreaks(
  groups: FlowGroup[],
  breaks: Record<string, Record<string, string>> | undefined,
  where: string,
): FlowGroup[] {
  const errors = Object.keys(breaks ?? {})
    .filter((id) => !groups.some((group) => group.flows.some((flow) => flow.id === id)))
    .map((id) => `${where} breaks: ${id} is not a flowchart of the specification on the page`);
  const broken = groups.map((group) => ({
    ...group,
    flows: group.flows.map((flow) => {
      let source = flow.source;
      for (const [box, label] of Object.entries(breaks?.[flow.id] ?? {})) {
        const at = `${where} breaks ${flow.id} ${box}`;
        const found = labelsOf(source, box);
        const [only] = found;
        if (found.length !== 1 || !only) {
          errors.push(`${at}: the flowchart does not label the box once`);
          continue;
        }
        if (only.text.replaceAll(/<br\s*\/?>/gi, "") !== label.replaceAll("\n", "")) {
          errors.push(`${at}: ${label.replaceAll("\n", " / ")} is not the label of the box with its lines broken`);
          continue;
        }
        source = `${source.slice(0, only.start)}${label.replaceAll("\n", "<br/>")}${source.slice(only.end)}`;
      }
      return source === flow.source ? flow : { ...flow, source };
    }),
  }));
  if (errors.length > 0) throw new Error(`the texts do not match the specification:\n${errors.join("\n")}`);
  return broken;
}
