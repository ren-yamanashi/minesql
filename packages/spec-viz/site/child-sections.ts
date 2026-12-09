import type { HeadingSection } from "../extract/section-lines.ts";
import { withSubsections } from "../extract/section-lines.ts";

/** The document of an id `<document>#<rest>`. */
const documentOf = (id: string): string => id.slice(0, id.indexOf("#"));

/**
 * The sections the ids name, each `##` with its `###` (see withSubsections), or why one cannot be: an id that is no
 * `##` or `###` heading of a document of the specification (`headings`).
 */
export function namedSections(
  ids: string[],
  headings: (document: string) => HeadingSection[],
): { sections: string[]; errors: string[] } {
  const errors: string[] = [];
  const sections = ids.flatMap((id) => {
    const found = withSubsections(headings(documentOf(id)), id);
    if (found.length === 0) errors.push(`${id} is not a section of the specification`);
    return found;
  });
  return { sections: [...new Set(sections)], errors };
}

/** What a child page shows of the module's documents: a whole document, or sections. */
export type Shown = { page: string; document: string } | { page: string; sections: string[] };

/**
 * The pages of `shown` (by `page`, the texts' id) that show a section another one does: a section of a document a page
 * shows as a whole, or a section two pages name, each with the section.
 */
export function shownTwice(shown: Shown[]): { page: string; section: string }[] {
  const documents = new Map(shown.flatMap((one) => ("document" in one ? [[one.document, one.page]] : [])));
  const named = new Map<string, string>();
  return shown.flatMap((one) =>
    "sections" in one
      ? one.sections.flatMap((section) => {
          const other = documents.get(documentOf(section)) ?? named.get(section);
          named.set(section, named.get(section) ?? one.page);
          return other === undefined ? [] : [{ page: one.page, section }];
        })
      : [],
  );
}

/** The documents a child page reads: its document, or the documents of its sections and of its tables. */
export function childDocuments(child: { document?: string; sections?: string[]; tables?: string[] }): string[] {
  if (child.document !== undefined) return [child.document];
  return [...new Set([...(child.sections ?? []), ...(child.tables ?? [])].map(documentOf))];
}
