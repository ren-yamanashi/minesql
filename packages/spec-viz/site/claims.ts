import type { PhrasingContent, RootContent } from "mdast";
import type { ClaimEntry, DocumentClaims } from "../extract/claims.ts";
import { inlineMarkdown } from "../extract/markdown.ts";
import { searchWords } from "./claim-search.ts";
import { placeText, sourcePlace } from "./claim-sources.ts";

/** A claim with the words the reader's filter looks for in it. */
export interface PageClaim extends ClaimEntry {
  /** The words of the claim, of the lines under it and of the places of its sources, normalized (see searchWords). */
  search: string;
}

/** The claims of one subsection, with the page that shows the document its heading links to. */
export interface PageClaimGroup {
  id: string;
  heading: PhrasingContent[];
  page?: { path: string; title: string };
  claims: PageClaim[];
}

/** The section `## 論理モデルの主張とソースの対応` of a document as the page shows it. */
export interface PageClaims {
  id: string;
  title: string;
  /** The paragraphs under its heading; none when the page does not show the section itself. */
  intro: RootContent[];
  groups: PageClaimGroup[];
  /** The texts of the items and the paragraphs the page shows, as coverage names the parts of a section. */
  texts: string[];
}

function entryTexts(entry: ClaimEntry): string[] {
  return [inlineMarkdown(entry.text), ...entry.notes.flatMap(entryTexts)];
}

function entryLinks(nodes: PhrasingContent[]): string[] {
  return nodes.flatMap((node) => {
    if (node.type === "link") return [node.url];
    return "children" in node ? entryLinks(node.children as PhrasingContent[]) : [];
  });
}

function entryPlaces(entry: ClaimEntry): string[] {
  const places = entryLinks(entry.text).flatMap((url) => {
    const place = sourcePlace(url);
    return place ? [placeText(place)] : [];
  });
  return [...places, ...entry.notes.flatMap(entryPlaces)];
}

/** The claim with the words its filter looks for: its texts without the backticks of code spans, and its places. */
export function pageClaim(entry: ClaimEntry): PageClaim {
  const words = [...entryTexts(entry).map((text) => text.replaceAll("`", "")), ...entryPlaces(entry)];
  return { ...entry, search: searchWords(words.join("\n")) };
}

/**
 * The claims of the document the page shows: the section itself (its paragraphs) when `named` has its id, and the
 * subsections `named` has. Lists the ids of `named` that are neither, and the parts of a named subsection that cannot
 * be read with their lines (see documentClaims). `pageOf` gives the page that shows a document.
 */
export function pageClaims(
  read: DocumentClaims,
  title: string,
  named: string[],
  pageOf: (document: string) => { path: string; title: string } | undefined,
): { claims: PageClaims } | { errors: string[] } {
  const document = read.id.slice(0, read.id.indexOf("#"));
  const failed = new Set(read.errors.map((error) => error.section));
  const errors = named.flatMap((id) => {
    if (failed.has(id)) {
      return read.errors
        .filter((error) => error.section === id)
        .map((error) => `${id}: ${document}:${error.line}: ${error.reason}`);
    }
    return id === read.id || read.groups.some((group) => group.id === id) ? [] : [`${id}: not a section of ${read.id}`];
  });
  if (errors.length > 0) return { errors };
  const intro = named.includes(read.id) ? read.intro : [];
  const groups = read.groups
    .filter((group) => named.includes(group.id))
    .map(({ document: linked, ...group }) => {
      const page = linked === undefined ? undefined : pageOf(linked);
      return { ...group, ...(page ? { page } : {}), claims: group.claims.map(pageClaim) };
    });
  const texts = [
    ...intro.flatMap((node) => (node.type === "paragraph" ? [inlineMarkdown(node.children)] : [])),
    ...groups.flatMap((group) => group.claims.flatMap(entryTexts)),
  ];
  return { claims: { id: read.id, title, intro, groups, texts } };
}
