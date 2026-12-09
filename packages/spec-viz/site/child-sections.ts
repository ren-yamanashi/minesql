import { isModuleDocument } from "../extract/document-groups.ts";
import type { HeadingSection } from "../extract/section-lines.ts";
import { withSubsections } from "../extract/section-lines.ts";
import type { ModuleSpec } from "../extract/types.ts";

/** The document of an id `<document>#<rest>`. */
const documentOf = (id: string): string => id.slice(0, id.indexOf("#"));

/**
 * The sections the ids name, each with the sections under it (see withSubsections) but those another page names
 * (`others`) with the sections under them, or why one cannot be: an id that is no heading of a document of the
 * specification under its title (`headings`).
 */
export function namedSections(
  ids: string[],
  headings: (document: string) => HeadingSection[],
  others: ReadonlySet<string> = new Set(),
): { sections: string[]; errors: string[] } {
  const errors: string[] = [];
  const sections = ids.flatMap((id) => {
    const all = headings(documentOf(id));
    const found = withSubsections(all, id);
    if (found.length === 0) errors.push(`${id} is not a section of the specification`);
    const away = new Set(
      found.flatMap((below) =>
        below !== id && others.has(below) && !ids.includes(below) ? withSubsections(all, below) : [],
      ),
    );
    return found.filter((section) => !away.has(section));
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

/** What a child page shows, by its texts' id, under the page above (`parent`, a module's slug for a module's page). */
interface ShowingPage {
  id: string;
  parent: string;
  document?: string;
  sections?: string[];
  tables?: string[];
}

/**
 * The sections two child pages of any modules show, and the byte tables of a section the page above does not show (a
 * module's page shows the sections of its documents no child page shows).
 */
export function sharedSectionErrors(pages: ShowingPage[], modules: ModuleSpec[]): string[] {
  const shown = pages.flatMap((page): Shown[] =>
    page.document !== undefined
      ? [{ page: page.id, document: page.document }]
      : page.sections
        ? [{ page: page.id, sections: page.sections }]
        : [],
  );
  const twice = shownTwice(shown).map(({ page, section }) => `${page} sections: ${section} is shown by another page`);
  const showsIn = (one: Shown, section: string) =>
    "document" in one ? section.startsWith(`${one.document}#`) : one.sections.includes(section);
  const shows = (page: string, section: string) => {
    const above = shown.find((one) => one.page === page);
    if (above) return showsIn(above, section);
    const module = modules.find((one) => one.slug === page);
    const own = module !== undefined && isModuleDocument(module, documentOf(section));
    return own && !shown.some((one) => showsIn(one, section));
  };
  return [
    ...twice,
    ...pages.flatMap((page) =>
      (page.tables ?? [])
        .filter((section) => !shows(page.parent, section))
        .map((section) => `${page.id} tables: ${section} is not a section the page above shows`),
    ),
  ];
}

/** The documents a child page reads: its document, or the documents of its sections and of its tables. */
export function childDocuments(child: { document?: string; sections?: string[]; tables?: string[] }): string[] {
  if (child.document !== undefined) return [child.document];
  return [...new Set([...(child.sections ?? []), ...(child.tables ?? [])].map(documentOf))];
}
