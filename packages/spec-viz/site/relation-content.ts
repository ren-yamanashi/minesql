import type { RelationSpec } from "../extract/relation-spec.ts";
import type { SpecSection } from "../extract/spec-sections.ts";
import type { LayoutTable } from "./layouts.ts";
import { coverageErrors } from "./relation-coverage.ts";
import { mapViewId } from "./relation-map.ts";
import { anchorOf, type BlockSource, nodeBlocks, sectionBlocks, type SpecBlock } from "./relation-blocks.ts";
import type { RelationTexts, ShownTexts } from "./relation-texts.ts";
import { allSteps, groupSequences, openingSections, type PageSequence } from "./sequences.ts";

/** A section of the specification the page shows, with the sections its messages open. */
export interface ShownSection {
  id: string;
  anchor: string;
  heading: string;
  blocks: SpecBlock[];
  letters: { id: string; heading: string; blocks: SpecBlock[] }[];
}

/** A step of the main flow: the subsection a note of the stage begins, what it says, and the table it ends with. */
export interface FlowStep {
  heading: string;
  text: string;
  /** The subsection's table and what follows it, as the specification writes them. */
  extra: SpecBlock[];
}

/** The parts of a relation's page in their order, made of the texts and the sections of the specification. */
export interface RelationParts {
  purpose: string;
  why: { heading: string; features: SpecBlock[]; columns: string[]; rows: string[][] };
  /** The map is the LikeC4 view `mapView`, under its caption. */
  journey: { heading: string; map: string; mapView: string; layers: ShownSection };
  inside: {
    heading: string;
    flow: {
      heading: string;
      hint: string;
      anchor: string;
      intro: SpecBlock[];
      sequence?: PageSequence;
      steps: FlowStep[];
      next?: { step: string; anchor: string; go: string; back: string };
    };
    frame: {
      heading: string;
      anchor: string;
      before: SpecBlock[];
      band?: LayoutTable;
      beside: SpecBlock[];
      after: SpecBlock[];
    };
  };
  details: { heading: string; sections: ShownSection[]; notes: ShownSection };
  /** The element of the page each section shown in the page's flow is at, keyed by the section's id. */
  anchors: Record<string, string>;
}

/**
 * The parts of the page, the ids of the sections of the specification they show, and the mismatches between the texts
 * and the specification: a section the texts name that the specification lacks, a comparison row or step that is not a
 * subsection (or a subsection without one), a step no note of the stage begins, a message name no message has, and a
 * section of the shown documents that the page neither shows nor lists as unshown.
 */
export function relationParts(texts: RelationTexts, spec: RelationSpec, slug: string) {
  const where = `relations/${slug}`;
  const sections = new Map(spec.shown.flatMap((document) => document.sections).map((section) => [section.id, section]));
  const errors: string[] = [];
  const section = (id: string, what: string): SpecSection | undefined => {
    const found = sections.get(id);
    if (!found) errors.push(`${where} ${what}: ${id} is not a section of the specification`);
    return found;
  };
  const shownTexts = [texts.journey.layers, ...texts.details.sections, texts.details.notes];
  const letterIds = shownTexts.flatMap((shown) => Object.values(shown.messages ?? {}));
  const { why, inside } = texts;
  const { next } = inside.flow;
  const comparison = section(why.comparison.section, "why comparison");
  const flowSection = section(inside.flow.section, "inside flow");
  const elsewhere = new Set([
    why.features,
    why.comparison.section,
    ...(comparison?.children ?? []),
    inside.flow.section,
    ...(flowSection?.children ?? []),
    inside.frame.section,
    inside.frame.beside,
    ...shownTexts.map((shown) => shown.section),
    ...letterIds,
    ...Object.keys(texts.unshown),
  ]);
  const titled = groupSequences(
    { flows: [], unread: [], sequences: spec.sequences, unreadSequences: spec.unreadSequences },
    texts.sequences,
    [],
  );
  const sequences = new Map(titled.map((sequence) => [sequence.id, sequence]));
  for (const shown of shownTexts) {
    const opened = shown.messages;
    if (!opened) continue;
    const sequence = sequences.get(shown.section);
    if (!sequence) errors.push(`${where} messages: ${shown.section} has no sequence diagram`);
    if (!sequence) continue;
    const opening = openingSections(sequence, opened);
    sequences.set(sequence.id, opening.sequence);
    errors.push(...opening.unmatched.map((name) => `${where} messages: no message of ${shown.section} is ${name}`));
  }
  const source: BlockSource = {
    documents: new Map(spec.shown.map((document) => [document.document, document])),
    sections,
    sequences,
    elsewhere,
  };
  const shownIds: string[] = [];
  const blocksOf = (id: string, what: string) => {
    if (!section(id, what)) return [];
    const made = sectionBlocks(id, source);
    shownIds.push(...made.shown);
    return made.blocks;
  };
  const shownSection = (shown: ShownTexts, what: string): ShownSection => ({
    id: shown.section,
    anchor: anchorOf(shown.section),
    heading: shown.heading ?? sections.get(shown.section)?.title ?? "",
    blocks: blocksOf(shown.section, what),
    letters: Object.values(shown.messages ?? {}).map((id) => ({
      id,
      heading: sections.get(id)?.title ?? "",
      blocks: blocksOf(id, `${what} messages`),
    })),
  });

  const rows = rowsOf(texts, comparison, errors, where);
  shownIds.push(...(comparison ? [comparison.id, ...comparison.children] : []));
  const flowBlocks = blocksOf(inside.flow.section, "inside flow");
  const sequence = flowBlocks.find((block) => block.kind === "sequence")?.sequence;
  if (!sequence) errors.push(`${where} inside flow: ${inside.flow.section} has no sequence diagram`);
  const steps = stepsOf(texts, flowSection, sequence, source, errors, where);
  shownIds.push(...(flowSection?.children ?? []));
  const frameBlocks = blocksOf(inside.frame.section, "inside frame");
  const bandAt = frameBlocks.findIndex((block) => block.kind === "band");
  const band = frameBlocks[bandAt];
  const parts: RelationParts = {
    purpose: texts.purpose,
    why: {
      heading: why.heading,
      features: blocksOf(why.features, "why features"),
      columns: why.comparison.columns,
      rows,
    },
    journey: {
      heading: texts.journey.heading,
      map: texts.journey.map,
      mapView: mapViewId(slug),
      layers: shownSection(texts.journey.layers, "journey layers"),
    },
    inside: {
      heading: inside.heading,
      flow: {
        heading: inside.flow.heading,
        hint: inside.flow.hint,
        anchor: anchorOf(inside.flow.section),
        intro: flowBlocks.filter((block) => block.kind !== "sequence"),
        ...(sequence ? { sequence } : {}),
        steps,
        ...(next ? { next: { step: next.step, anchor: anchorOf(next.section), go: next.go, back: next.back } } : {}),
      },
      frame: {
        heading: inside.frame.heading,
        anchor: anchorOf(inside.frame.section),
        before: bandAt === -1 ? frameBlocks : frameBlocks.slice(0, bandAt),
        ...(band?.kind === "band" ? { band: band.table } : {}),
        beside: blocksOf(inside.frame.beside, "inside frame beside"),
        after: bandAt === -1 ? [] : frameBlocks.slice(bandAt + 1),
      },
    },
    details: {
      heading: texts.details.heading,
      sections: texts.details.sections.map((shown, index) => shownSection(shown, `details sections ${index}`)),
      notes: shownSection(texts.details.notes, "details notes"),
    },
    anchors: {},
  };
  parts.anchors = anchorsOf(parts);
  if (next && !steps.some((step) => step.heading === next.step)) {
    errors.push(`${where} inside flow next: ${next.step} is not a step`);
  }
  if (next) section(next.section, "inside flow next");
  errors.push(...coverageErrors(spec, texts.unshown, shownIds, where));
  return { parts, shown: shownIds, sections, errors };
}

/** The elements the page gives the sections it shows in its flow (not in a message's contents), keyed by id. */
function anchorsOf(parts: RelationParts): Record<string, string> {
  const { flow, frame } = parts.inside;
  const sections = [parts.journey.layers, ...parts.details.sections, parts.details.notes];
  const blocks = [...sections.flatMap((shown) => shown.blocks), ...flow.intro, ...frame.before, ...frame.after];
  return Object.fromEntries([
    ...sections.map((shown) => [shown.id, shown.anchor]),
    ...blocks.flatMap((block) => (block.kind === "heading" ? [[block.id, block.anchor]] : [])),
  ]);
}

function rowsOf(texts: RelationTexts, comparison: SpecSection | undefined, errors: string[], where: string) {
  const { columns, rows } = texts.why.comparison;
  const titles = comparison?.children.map((id) => id.slice(id.indexOf("#") + 1)) ?? [];
  errors.push(
    ...titles.filter((title) => !(title in rows)).map((title) => `${where} why comparison: no row for ${title}`),
    ...Object.keys(rows)
      .filter((name) => !titles.includes(name))
      .map((name) => `${where} why comparison: ${name} is not a subsection of the specification`),
    ...Object.entries(rows)
      .filter(([, cells]) => cells.length !== columns.length - 1)
      .map(([name]) => `${where} why comparison: the row ${name} does not have ${columns.length - 1} cells`),
  );
  return titles.filter((title) => title in rows).map((title) => [title, ...(rows[title] ?? [])]);
}

function stepsOf(
  texts: RelationTexts,
  flow: SpecSection | undefined,
  sequence: PageSequence | undefined,
  source: BlockSource,
  errors: string[],
  where: string,
): FlowStep[] {
  const { steps } = texts.inside.flow;
  const children = (flow?.children ?? []).flatMap((id) => source.sections.get(id) ?? []);
  const notes = allSteps(sequence?.nodes ?? []).flatMap((step) => (step.kind === "note" ? [step.text] : []));
  errors.push(
    ...children
      .filter((child) => !(child.title in steps))
      .map((child) => `${where} inside flow steps: no text for ${child.title}`),
    ...Object.keys(steps)
      .filter((title) => !children.some((child) => child.title === title))
      .map((title) => `${where} inside flow steps: ${title} is not a subsection of the specification`),
    ...children
      .filter((child) => !notes.some((note) => note.startsWith(child.title)))
      .map((child) => `${where} inside flow steps: no note of the stage begins with ${child.title}`),
  );
  return children.map((child) => {
    const document = source.documents.get(child.document);
    const at = child.own.findIndex((node) => node.type === "table");
    const extra =
      at === -1 || !document ? [] : child.own.slice(at).flatMap((node) => nodeBlocks(node, document, source));
    return { heading: child.title, text: steps[child.title] ?? "", extra };
  });
}
