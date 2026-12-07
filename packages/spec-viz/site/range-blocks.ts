import type { PageRanges } from "./ranges.ts";
import type { SpecBlock } from "./relation-blocks.ts";
import type { RelationParts, ShownSection } from "./relation-content.ts";

/**
 * The parts of a relation's page with each drawing of ranges right after the heading of the first section it is drawn
 * from, among the blocks of the sections the page shows. Lists a drawing whose section's heading the page does not
 * show among those blocks (a section the page shows under a heading of its own texts, or not at all).
 */
export function withRangeBlocks(
  parts: RelationParts,
  ranges: PageRanges[],
  where: string,
): { parts: RelationParts; errors: string[] } {
  if (ranges.length === 0) return { parts, errors: [] };
  const placed = new Set<string>();
  const add = (blocks: SpecBlock[]): SpecBlock[] =>
    blocks.flatMap((block) => {
      if (block.kind !== "heading") return [block];
      const under = ranges.filter((drawing) => drawing.from[0] === block.id);
      for (const drawing of under) placed.add(drawing.id);
      return [block, ...under.map((drawing): SpecBlock => ({ kind: "ranges", ranges: drawing }))];
    });
  const shown = (section: ShownSection): ShownSection => ({
    ...section,
    blocks: add(section.blocks),
    letters: section.letters.map((letter) => ({ ...letter, blocks: add(letter.blocks) })),
  });
  const { why, journey, inside, details } = parts;
  const { flow, frame } = inside;
  const next: RelationParts = {
    ...parts,
    why: { ...why, features: add(why.features) },
    journey: { ...journey, layers: shown(journey.layers) },
    inside: {
      ...inside,
      flow: { ...flow, intro: add(flow.intro), steps: flow.steps.map((step) => ({ ...step, extra: add(step.extra) })) },
      frame: { ...frame, before: add(frame.before), beside: add(frame.beside), after: add(frame.after) },
    },
    details: { ...details, sections: details.sections.map(shown), notes: shown(details.notes) },
  };
  const errors = ranges
    .filter((drawing) => !placed.has(drawing.id))
    .map((drawing) => `${where} ranges ${drawing.id}: the page shows no heading of ${drawing.from[0] ?? ""}`);
  return { parts: next, errors };
}
