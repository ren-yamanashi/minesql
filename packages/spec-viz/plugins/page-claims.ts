import { readFileSync } from "node:fs";
import { join } from "node:path";
import type { CoverageTexts } from "../c4/texts-yaml-coverage.ts";
import { claimsTitle, documentClaims } from "../extract/claims.ts";
import type { ChildPage } from "../site/children.ts";
import { type PageClaims, pageClaims } from "../site/claims.ts";
import type { ModuleSpec } from "../extract/types.ts";

/** The page that shows a document: its path and its title. */
export type DocumentPage = { path: string; title: string };

/**
 * The claims of each document the page shows (`documents`, relative to docs/specification) that `coverage` names
 * sections of as claims (`claims: true`), in the order of the documents. Throws, listing every mismatch: a document
 * without the section of the claims, a named section that is not that section or a subsection of it, and the parts of
 * a named subsection that cannot be read, with their lines.
 */
export function moduleClaims(
  specRoot: string,
  documents: string[],
  coverage: CoverageTexts | undefined,
  pageOf: (document: string) => DocumentPage | undefined,
  where: string,
): PageClaims[] {
  const named = Object.entries(coverage?.sections ?? {}).flatMap(([id, shown]) => (shown.claims ? [id] : []));
  const errors: string[] = [];
  const claims = documents.flatMap((document) => {
    const own = named.filter((id) => id.startsWith(`${document}#`));
    if (own.length === 0) return [];
    const read = documentClaims(readFileSync(join(specRoot, document), "utf8"), document);
    if (!read) {
      errors.push(`${where} claims ${document}: no section ${claimsTitle}`);
      return [];
    }
    const found = pageClaims(read, claimsTitle, own, pageOf);
    if ("errors" in found) {
      errors.push(...found.errors.map((error) => `${where} claims ${error}`));
      return [];
    }
    return [found.claims];
  });
  if (errors.length > 0) throw new Error(`the claims cannot be drawn:\n${errors.join("\n")}`);
  return claims;
}

/**
 * The page that shows each document of the modules: a child page of a document shows its own, and a module's page the
 * others under the module's directory (`paths`, keyed by the module's slug, see moduleDocumentPaths), including those
 * child pages show sections of.
 */
export function documentPages(
  modules: ModuleSpec[],
  children: ChildPage[],
  paths: Record<string, string[]>,
): Map<string, DocumentPage> {
  const pages = new Map<string, DocumentPage>();
  for (const module of modules) {
    for (const document of paths[module.slug] ?? []) {
      pages.set(document, { path: `/${module.slug}`, title: module.entry.name });
    }
  }
  for (const { document, path, title } of children) if (document !== undefined) pages.set(document, { path, title });
  return pages;
}
