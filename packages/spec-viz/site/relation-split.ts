import type { SpecSections } from "../extract/coverage-sections.ts";
import { sectionParts } from "../extract/section-parts.ts";
import type { PageNote } from "./flows.ts";
import type { SpecBlock } from "./relation-blocks.ts";
import type { RelationParts, ShownSection } from "./relation-content.ts";
import type { RelationTexts } from "./relation-texts.ts";
import type { RelationClassDiagram, RelationSection } from "./relations.ts";
import type { DrawingKind } from "./section-coverage.ts";

type Inside = RelationParts["inside"];

/** The parts of a relation's texts one page shows: those of the sections the page shows. */
export interface ShownParts {
  purpose?: string;
  why?: RelationParts["why"];
  journey?: RelationParts["journey"];
  inside?: { heading: string; flow?: Inside["flow"]; frame?: Inside["frame"] };
  details?: { heading: string; sections: ShownSection[]; notes?: ShownSection };
  /** The element of the page each section shown in the page's flow is at, keyed by the section's id. */
  anchors: Record<string, string>;
}

/** What a page shows of its relation's texts. */
export interface RelationShown {
  parts: ShownParts;
  /** The classDiagrams of the documents whose sections the parts do not show, drawn among the details. */
  classes?: RelationSection<RelationClassDiagram>;
  /** The classDiagrams of the specification the page's flows draw (`order`), drawn there and not among the details. */
  placed?: RelationClassDiagram[];
  /** The drawings and tables of the specification the parts draw, with their kinds, by the ids coverage names. */
  drawn?: [string, DrawingKind][];
  /** The texts of the parts of the specification the parts show as they are written. */
  texts?: string[];
  /** The items of the specification drawn at the end of a section of `relationPlaces`, keyed by the section's id. */
  notes?: Record<string, PageNote[]>;
}

/**
 * A page of a relation: the relation's page first, then its child pages, each with the sections it shows and the
 * drawings of other pages it draws in their place (`drawings`).
 */
export interface RelationPageScope {
  id: string;
  owns: (section: string) => boolean;
  drawings?: string[];
}

const documentOf = (id: string) => id.slice(0, id.indexOf("#"));
const headings = (blocks: SpecBlock[]) => blocks.flatMap((block) => (block.kind === "heading" ? [block.id] : []));
const shownIds = (shown: ShownSection) => [
  shown.id,
  ...headings(shown.blocks),
  ...shown.letters.flatMap((letter) => [letter.id, ...headings(letter.blocks)]),
];
const shownBlocks = (shown: ShownSection) => [...shown.blocks, ...shown.letters.flatMap((letter) => letter.blocks)];

interface Taken {
  parts: ShownParts;
  classes?: RelationSection<RelationClassDiagram>;
  /** The sections the parts show as they are written. */
  whole: Set<string>;
  /** The sections the parts show from their first table on (the steps of the main flow). */
  fromTable: string[];
  blocks: SpecBlock[];
}

/**
 * The parts of a relation's page (`shown`) each page of the relation shows: a part goes to the page that shows its
 * section, a classDiagram of the specification to the page that takes it (`drawings`) when one does, and the purpose to
 * the relation's page. Each page gets the drawings and the texts of the specification its parts show (see coverageOf).
 * Lists a part whose section no page shows, and a part whose sections two pages would split (the frame and its example,
 * the features and the comparison).
 */
export function splitRelation(
  shown: RelationShown,
  texts: RelationTexts,
  pages: RelationPageScope[],
  spec: SpecSections,
  where: string,
): { pages: Map<string, RelationShown>; errors: string[] } {
  const errors: string[] = [];
  const ownerOf = (id: string) => pages.find((page) => page.owns(id));
  const pageOf = (id: string, what: string): Taken | undefined => {
    const page = ownerOf(id);
    if (!page) errors.push(`${where} ${what}: no page shows ${id}`);
    return page ? take(page.id) : undefined;
  };
  const together = (first: string, second: string, what: string) => {
    if (ownerOf(first)?.id !== ownerOf(second)?.id) {
      errors.push(`${where} ${what}: ${second} is not shown by the page of ${first}`);
    }
  };
  const taken = new Map<string, Taken>();
  const take = (id: string): Taken => {
    const found = taken.get(id) ?? { parts: { anchors: {} }, whole: new Set(), fromTable: [], blocks: [] };
    taken.set(id, found);
    return found;
  };
  const { purpose, why, journey, inside, details } = shown.parts;
  const [top] = pages;
  if (purpose !== undefined && top) take(top.id).parts.purpose = purpose;
  const add = (page: Taken | undefined, ids: string[], blocks: SpecBlock[], set: (parts: ShownParts) => void) => {
    if (!page) return;
    set(page.parts);
    for (const id of ids) page.whole.add(id);
    page.blocks.push(...blocks);
  };
  if (why) {
    together(texts.why.features, texts.why.comparison.section, "why");
    const ids = [texts.why.features, ...headings(why.features)];
    add(pageOf(texts.why.features, "why"), ids, why.features, (parts) => (parts.why = why));
  }
  if (journey) {
    const { layers } = journey;
    add(pageOf(layers.id, "journey"), shownIds(layers), shownBlocks(layers), (parts) => (parts.journey = journey));
  }
  const insideOf = (parts: ShownParts) => (parts.inside ??= { heading: inside?.heading ?? "" });
  const { flow, frame } = inside ?? {};
  if (flow) {
    const { section } = texts.inside.flow;
    const page = pageOf(section, "inside flow");
    const steps = flow.steps.flatMap((step) => [...step.extra]);
    add(page, [section, ...headings(flow.intro)], [...flow.intro, ...steps], (parts) => (insideOf(parts).flow = flow));
    const withTable = flow.steps.filter((step) => step.extra.length > 0);
    page?.fromTable.push(...withTable.map((step) => `${documentOf(section)}#${step.heading}`));
  }
  if (frame) {
    const { section, beside } = texts.inside.frame;
    together(section, beside, "inside frame beside");
    const ids = [section, beside, ...headings([...frame.before, ...frame.beside, ...frame.after])];
    const band: SpecBlock[] = frame.band ? [{ kind: "band", table: frame.band }] : [];
    const blocks = [...frame.before, ...band, ...frame.beside, ...frame.after];
    add(pageOf(section, "inside frame"), ids, blocks, (parts) => (insideOf(parts).frame = frame));
  }
  const detailsOf = (parts: ShownParts) => (parts.details ??= { heading: details?.heading ?? "", sections: [] });
  for (const section of details?.sections ?? []) {
    const set = (parts: ShownParts) => detailsOf(parts).sections.push(section);
    add(pageOf(section.id, "details sections"), shownIds(section), shownBlocks(section), set);
  }
  const notes = details?.notes;
  if (notes) {
    const set = (parts: ShownParts) => (detailsOf(parts).notes = notes);
    add(pageOf(notes.id, "details notes"), shownIds(notes), shownBlocks(notes), set);
  }
  for (const diagram of shown.classes?.diagrams ?? []) {
    const taker = pages.find((candidate) => candidate.drawings?.includes(diagram.id));
    // A second diagram under one heading has a number after the heading's id.
    const page = taker ? take(taker.id) : pageOf(diagram.id.replace(/ \d+$/, ""), "classes");
    if (!page || !shown.classes) continue;
    detailsOf(page.parts);
    page.classes ??= { ...shown.classes, diagrams: [] };
    page.classes.diagrams.push(diagram);
  }
  const result = new Map<string, RelationShown>();
  for (const page of pages) {
    const own = taken.get(page.id);
    if (!own) continue;
    const anchors = Object.entries(shown.parts.anchors).filter(([id]) => page.owns(id));
    result.set(page.id, {
      parts: { ...own.parts, anchors: Object.fromEntries(anchors) },
      ...(own.classes ? { classes: own.classes } : {}),
      ...coverageOf(own, spec),
    });
  }
  return { pages: result, errors };
}

/**
 * The drawings and the texts of the specification a page's parts show: every part of a section they show as it is
 * written (but for its `####` subsections they do not show), and of a step of the main flow, the parts from its first
 * table on; then the drawings of ranges among their blocks and the classDiagrams.
 */
function coverageOf(taken: Taken, spec: SpecSections): Required<Pick<RelationShown, "drawn" | "texts">> {
  const drawn: [string, DrawingKind][] = [];
  const texts: string[] = [];
  const sections = [...taken.whole, ...taken.fromTable].flatMap((id) => {
    const found = spec.get(documentOf(id))?.sections.find((section) => section.id === id);
    return found ? [found] : [];
  });
  for (const section of sections) {
    const parts = sectionParts(section);
    const start = taken.whole.has(section.id) ? 0 : parts.findIndex((part) => part.kind === "table");
    let owner = section.id;
    for (const part of start === -1 ? [] : parts.slice(start)) {
      if (part.kind === "heading" && start === 0) owner = `${section.document}#${part.text}`;
      if (start === 0 && !taken.whole.has(owner)) continue;
      // A page names its drawings by their ids alone, so that of two diagrams of one id (a sequence diagram and a
      // classDiagram under one heading) only the first is counted.
      const named = drawn.some(([id]) => id === part.text);
      if (part.kind === "table" && !named) drawn.push([part.text, "table"]);
      else if (part.kind === "diagram" && !named) drawn.push([part.text, part.diagram ?? ""]);
      else if (part.kind !== "table" && part.kind !== "diagram") texts.push(part.text);
    }
  }
  for (const block of taken.blocks) {
    // A byte table drawn as a band is also named by its id among the byte tables (`<document>#<n>`).
    if (block.kind === "band") drawn.push([block.table.id, "table"]);
    if (block.kind === "ranges") drawn.push([block.ranges.id, "ranges"]);
  }
  for (const diagram of taken.classes?.diagrams ?? []) drawn.push([diagram.id, "classDiagram"]);
  return { drawn, texts };
}

/**
 * What the page shows of its relation's texts with the classDiagrams of the specification its flows draw (`placed`, by
 * their ids) taken out of the details: the classes' section is left out when none of its diagrams is left, and the
 * details when nothing is left in them.
 */
export function withPlacedClasses<T extends RelationShown>(shown: T, placed: ReadonlySet<string>): T {
  const { classes, ...rest } = shown;
  const moved = classes?.diagrams.filter((diagram) => placed.has(diagram.id)) ?? [];
  if (!classes || moved.length === 0) return shown;
  const left = classes.diagrams.filter((diagram) => !placed.has(diagram.id));
  const { details, ...parts } = shown.parts;
  const filled = details && (details.sections.length > 0 || details.notes !== undefined || left.length > 0);
  return {
    ...rest,
    parts: filled ? { ...parts, details } : parts,
    ...(left.length > 0 ? { classes: { ...classes, diagrams: left } } : {}),
    placed: moved,
  } as T;
}

/** The anchors of the sections a page's parts show under headings of their own, after which a child page is linked to. */
export function relationPlaces(parts: ShownParts): string[] {
  const { journey, inside, details } = parts;
  return [
    ...(journey ? [journey.layers.anchor] : []),
    ...(inside?.flow ? [inside.flow.anchor] : []),
    ...(inside?.frame ? [inside.frame.anchor] : []),
    ...(details?.sections.map((section) => section.anchor) ?? []),
    ...(details?.notes ? [details.notes.anchor] : []),
  ];
}
