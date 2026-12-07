import { overviewTag } from "../c4/overview.ts";
import type { C4Relation } from "../c4/types.ts";
import type { RelationSpec } from "../extract/relation-spec.ts";
import type { ModelDiagram } from "../extract/models.ts";
import type { ModuleEntry } from "../extract/types.ts";
import { withRangeBlocks } from "./range-blocks.ts";
import { pageRanges } from "./ranges.ts";
import type { SitePage } from "./pages.ts";
import type { SpecBlock } from "./relation-blocks.ts";
import { type RelationParts, relationParts } from "./relation-content.ts";
import type { RelationShown } from "./relation-split.ts";
import type { RelationTexts } from "./relation-texts.ts";
import { sequenceTitleErrors } from "./sequences.ts";

/** A classDiagram of the specification as the page draws it. */
export interface RelationClassDiagram {
  id: string;
  /** Empty when the page shows no title above the diagram. */
  title: string;
  /** The mermaid source, drawn as it is. */
  source: string;
}

/** A section of a relation's page: its heading, its hint and its diagrams. */
export interface RelationSection<D> {
  heading: string;
  hint: string;
  diagrams: D[];
}

/**
 * What a relation's page shows: the parts made of its texts and the sections of the specification, then the
 * classDiagrams of the documents it does not show sections of (`reference/`). The parts of the documents of its child
 * pages are on those pages (see splitRelation).
 */
export interface RelationContent extends RelationShown {
  /** The elements the overview's relation joins: clicking its line opens the page. */
  ends: [string, string];
  hint: string;
}

/**
 * The overview draws the line of a relation that opens a page of its own in this LikeC4 color, solid; `hex` is the
 * color LikeC4 draws the line in, for the page. LikeC4 draws a line's label translucent over the line, and the label of
 * this color hides the line under it.
 */
export const relationColor = { name: "red", hex: "#AC4D39" };

/** The module table's row of the directory `<number>_<slug>`: the row that titles the page of the relation `slug`. */
export function relationEntry(slug: string, entries: ModuleEntry[]): ModuleEntry | undefined {
  return entries.find((entry) => entry.dir?.replace(/^\d+_/, "") === slug);
}

/**
 * The page of the relation whose texts are `texts`, at `/<slug>`, titled with `entry`: the module table's row of the
 * directory `<number>_<slug>`. Throws, listing every mismatch, when no row has such a directory, the overview has no relation
 * of the texts' id, the texts' titles do not match the diagrams of the specification, a classDiagram of the
 * specification is not drawn, the parts do not match the specification (see relationParts), or a drawing of ranges of
 * the relation's `models` cannot be drawn under the heading of its section (see pageRanges and withRangeBlocks).
 */
export function relationPage(
  slug: string,
  entry: ModuleEntry | undefined,
  overviewRelations: C4Relation[],
  texts: RelationTexts,
  spec: RelationSpec,
  models: ModelDiagram[] = [],
): SitePage {
  const where = `relations/${slug}`;
  const relation = overviewRelations.find((candidate) => candidate.id === texts.relation);
  const group = { flows: [], unread: [], sequences: spec.sequences, unreadSequences: spec.unreadSequences };
  const made = relationParts(texts, spec, slug);
  const sections = [...made.sections.values()].map((section) => ({ id: section.id, nodes: section.own, at: 0 }));
  const ranges = pageRanges(models, texts.ranges, sections, where);
  const placed = withRangeBlocks(made.parts, ranges.ranges, where);
  const shownDocuments = new Set(spec.shown.map((document) => document.document));
  const classes = spec.classes.filter((diagram) => !shownDocuments.has(diagram.id.slice(0, diagram.id.indexOf("#"))));
  const errors = [
    ...(entry ? [] : [`${where}: no module of the specification has the directory of ${slug}`]),
    ...(relation ? [] : [`${where} relation: ${texts.relation} is not a relation of the overview`]),
    ...sequenceTitleErrors([group], texts.sequences, where),
    ...made.errors,
    ...ranges.errors,
    ...placed.errors,
    ...classTitleErrors(classes, spec, texts.details.classes.titles, where),
    ...classCountErrors(spec, classes.length + classBlocks(made.parts), where),
  ];
  if (errors.length > 0 || !entry || !relation) {
    throw new Error(`the texts do not match the specification:\n${errors.join("\n")}`);
  }
  const { heading, hint, titles } = texts.details.classes;
  return {
    path: `/${slug}`,
    viewId: slug,
    title: entry.name,
    color: relationColor.hex,
    relation: {
      ends: [relation.source, relation.target],
      hint: texts.hint,
      parts: placed.parts,
      classes: {
        heading,
        hint,
        diagrams: classes.map((diagram) => ({
          id: diagram.id,
          title: titles[diagram.id] ?? "",
          source: diagram.source,
        })),
      },
    },
  };
}

/**
 * The relations, those of the overview with an id of `ids` (the relations that open a page) in the relations' color, and
 * in every other view the relations between the same two elements, so that a module's page draws the line as the
 * overview does.
 */
export function colorRelations(relations: C4Relation[], ids: string[]): C4Relation[] {
  const opening = relations.filter((relation) => relation.tag === overviewTag && ids.includes(relation.id));
  const opens = (relation: C4Relation) =>
    opening.some((overview) => overview.source === relation.source && overview.target === relation.target);
  return relations.map((relation) => (opens(relation) ? { ...relation, color: relationColor.name } : relation));
}

/**
 * The pages of the modules and of the relations in the order of the module table, after the overview; a child page
 * stays right after the page of its module or relation.
 */
export function withRelationPages(pages: SitePage[], relationPages: SitePage[], entries: ModuleEntry[]): SitePage[] {
  const [overview, ...modules] = pages;
  const all = [...pages, ...relationPages];
  const titleOf = (page: SitePage): string => {
    const above = all.find((candidate) => candidate.path === page.parent);
    return above ? titleOf(above) : page.title;
  };
  const row = (page: SitePage) => entries.findIndex((entry) => entry.name === titleOf(page));
  return [...(overview ? [overview] : []), ...[...modules, ...relationPages].sort((a, b) => row(a) - row(b))];
}

function classTitleErrors(
  drawn: RelationSpec["classes"],
  spec: RelationSpec,
  titles: Record<string, string>,
  where: string,
): string[] {
  const ids = drawn.map((diagram) => diagram.id);
  const specified = [...ids, ...spec.unreadClasses.map((diagram) => diagram.id)];
  const written = Object.keys(titles);
  return [
    ...ids.filter((id) => !written.includes(id)).map((id) => `${where} classes: no title for ${id}`),
    ...written
      .filter((id) => !specified.includes(id))
      .map((id) => `${where} classes: ${id} is not in the specification`),
  ];
}

function classCountErrors(spec: RelationSpec, drawn: number, where: string): string[] {
  if (drawn === spec.classCount) return [];
  return [
    `${where} classes: ${drawn} of the ${spec.classCount} classDiagrams of the specification are drawn`,
    ...spec.unreadClasses.map((diagram) => `${where} classes: ${diagram.id} is not drawn (${diagram.reason})`),
  ];
}

/** The classDiagrams the parts draw among the sections of the specification. */
function classBlocks(parts: RelationParts): number {
  const sections = [parts.journey.layers, ...parts.details.sections, parts.details.notes];
  const { flow, frame } = parts.inside;
  const blocks: SpecBlock[] = [
    ...parts.why.features,
    ...sections.flatMap((shown) => [...shown.blocks, ...shown.letters.flatMap((letter) => letter.blocks)]),
    ...flow.intro,
    ...flow.steps.flatMap((step) => step.extra),
    ...frame.before,
    ...frame.beside,
    ...frame.after,
  ];
  return blocks.filter((block) => block.kind === "diagram" && block.classDiagram).length;
}
