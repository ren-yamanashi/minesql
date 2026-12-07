import type { SupportItem, SupportMark, SupportRow, SupportTable } from "../extract/support-tables.ts";
import type { ModuleSpec } from "../extract/types.ts";
import type { SitePage } from "./pages.ts";

/** The table of support of a page: the page's path and title, its rows and the features no mark tells. */
export interface SupportSection {
  path: string;
  title: string;
  rows: SupportRow[];
  others: SupportItem[];
}

/**
 * What a page shows of the tables of support: every module's on the page of support (`path`), and its own at the end
 * of a module's page.
 */
export interface PageSupport {
  /** The path and the title of the page of support. */
  path: string;
  title: string;
  /** The heading of the features no mark tells. */
  othersHeading: string;
  sections: SupportSection[];
}

/** The words of the page of support: its path, its title, and the heading of the features no mark tells. */
export interface SupportWords {
  path: string;
  title: string;
  othersHeading: string;
}

/**
 * The pages with the tables of support: each module's page (the page of the module, the relation or the documents
 * across the specification whose directory the table is named after) with its own at its end, then the page of support
 * with all of them. Throws, listing every mismatch, when a table's directory is the directory of no page, or another
 * page takes the path of the page of support.
 */
export function withSupport(
  pages: SitePage[],
  modules: ModuleSpec[],
  tables: SupportTable[],
  words: SupportWords,
): SitePage[] {
  const errors: string[] = [];
  const sections = tables.flatMap((table): SupportSection[] => {
    const module = modules.find((candidate) => candidate.entry.dir === table.directory);
    const page = module && pages.find((candidate) => candidate.path === `/${module.slug}`);
    if (!page) {
      errors.push(`support/${table.directory}.md: ${table.directory} is the directory of no page`);
      return [];
    }
    return [{ path: page.path, title: page.title, rows: table.rows, others: table.others }];
  });
  if (pages.some((page) => page.path === words.path)) errors.push(`another page takes the path ${words.path}`);
  if (errors.length > 0) throw new Error(`the tables of support cannot be shown:\n${errors.join("\n")}`);
  const support = (shown: SupportSection[]): PageSupport => ({ ...words, sections: shown });
  const withOwn = pages.map((page) => {
    const own = sections.filter((section) => section.path === page.path);
    return own.length > 0 ? { ...page, support: support(own) } : page;
  });
  const supportPage: SitePage = {
    path: words.path,
    viewId: words.path.slice(1),
    title: words.title,
    withoutDiagram: true,
    across: true,
    support: support(sections),
  };
  return [...withOwn, supportPage];
}

/** The kind of a mark, which names its look and the words screen readers read for it. */
export type MarkKind = "yes" | "no" | "part";

const kinds: Record<SupportMark, MarkKind> = { "○": "yes", "×": "no", 一部: "part" };

export const markKind = (mark: SupportMark): MarkKind => kinds[mark];

/** How many rows of the table, at every level, have each mark. */
export function markCounts(rows: SupportRow[]): Record<MarkKind, number> {
  const counts: Record<MarkKind, number> = { yes: 0, no: 0, part: 0 };
  const count = (row: SupportRow) => {
    counts[markKind(row.mark)] += 1;
    row.rows.forEach(count);
  };
  rows.forEach(count);
  return counts;
}
