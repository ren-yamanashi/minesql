import { overviewTag } from "../c4/overview.ts";
import type { C4Relation } from "../c4/types.ts";
import type { RelationSpec } from "../extract/relation-spec.ts";
import type { ModuleEntry } from "../extract/types.ts";
import type { SitePage } from "./pages.ts";
import type { RelationTexts } from "./relation-texts.ts";
import { groupSequences, type PageSequence, sequenceTitleErrors } from "./sequences.ts";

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

/** What a relation's page shows: the order the messages are sent in, and their structure. */
export interface RelationContent {
  /** The elements the overview's relation joins: clicking its line opens the page. */
  ends: [string, string];
  hint: string;
  sequences: RelationSection<PageSequence>;
  classes: RelationSection<RelationClassDiagram>;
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
 * of the texts' id, the texts' titles do not match the diagrams of the specification, or a classDiagram of the
 * specification is not drawn.
 */
export function relationPage(
  slug: string,
  entry: ModuleEntry | undefined,
  overviewRelations: C4Relation[],
  texts: RelationTexts,
  spec: RelationSpec,
): SitePage {
  const where = `relations/${slug}`;
  const relation = overviewRelations.find((candidate) => candidate.id === texts.relation);
  const group = { flows: [], unread: [], sequences: spec.sequences, unreadSequences: spec.unreadSequences };
  const errors = [
    ...(entry ? [] : [`${where}: no module of the specification has the directory of ${slug}`]),
    ...(relation ? [] : [`${where} relation: ${texts.relation} is not a relation of the overview`]),
    ...sequenceTitleErrors([group], texts.sequences.titles, where),
    ...classTitleErrors(spec, texts.classes.titles, where),
    ...classCountErrors(spec, where),
  ];
  if (errors.length > 0 || !entry || !relation) {
    throw new Error(`the texts do not match the specification:\n${errors.join("\n")}`);
  }
  return {
    path: `/${slug}`,
    viewId: slug,
    title: entry.name,
    color: relationColor.hex,
    relation: {
      ends: [relation.source, relation.target],
      hint: texts.hint,
      sequences: {
        heading: texts.sequences.heading,
        hint: texts.sequences.hint,
        diagrams: groupSequences(group, texts.sequences.titles, []).sort((a, b) => a.at - b.at),
      },
      classes: {
        heading: texts.classes.heading,
        hint: texts.classes.hint,
        diagrams: spec.classes.map((diagram) => ({
          id: diagram.id,
          title: texts.classes.titles[diagram.id] ?? "",
          source: diagram.source,
        })),
      },
    },
  };
}

/** The relations, those of the overview with an id of `ids` (the relations that open a page) in the relations' color. */
export function colorRelations(relations: C4Relation[], ids: string[]): C4Relation[] {
  return relations.map((relation) =>
    relation.tag === overviewTag && ids.includes(relation.id) ? { ...relation, color: relationColor.name } : relation,
  );
}

/** The pages of the modules and of the relations in the order of the module table, after the overview. */
export function withRelationPages(pages: SitePage[], relationPages: SitePage[], entries: ModuleEntry[]): SitePage[] {
  const [overview, ...modules] = pages;
  const row = (page: SitePage) => entries.findIndex((entry) => entry.name === page.title);
  return [...(overview ? [overview] : []), ...[...modules, ...relationPages].sort((a, b) => row(a) - row(b))];
}

function classTitleErrors(spec: RelationSpec, titles: Record<string, string>, where: string): string[] {
  const ids = spec.classes.map((diagram) => diagram.id);
  const specified = [...ids, ...spec.unreadClasses.map((diagram) => diagram.id)];
  const written = Object.keys(titles);
  return [
    ...ids.filter((id) => !written.includes(id)).map((id) => `${where} classes: no title for ${id}`),
    ...written
      .filter((id) => !specified.includes(id))
      .map((id) => `${where} classes: ${id} is not in the specification`),
  ];
}

function classCountErrors(spec: RelationSpec, where: string): string[] {
  if (spec.classes.length === spec.classCount) return [];
  return [
    `${where} classes: ${spec.classes.length} of the ${spec.classCount} classDiagrams of the specification are drawn`,
    ...spec.unreadClasses.map((diagram) => `${where} classes: ${diagram.id} is not drawn (${diagram.reason})`),
  ];
}
