import { existsSync, readdirSync, readFileSync } from "node:fs";
import { join } from "node:path";
import { overviewTag } from "../c4/overview.ts";
import type { C4Model } from "../c4/types.ts";
import { relationSpec } from "../extract/relation-spec.ts";
import type { SpecData } from "../extract/types.ts";
import type { SitePage } from "../site/pages.ts";
import { parseRelationTexts } from "../site/relation-texts.ts";
import { colorRelations, relationPage } from "../site/relations.ts";
import { textsDir } from "./texts-files.ts";

/** The texts of the relations' pages: `<slug>.yaml` for the relation whose specification is `<number>_<slug>`. */
export const relationTextsDir = join(textsDir, "relations");

/**
 * The pages of the relations that have texts, and the model with the overview's lines of those relations drawn in the
 * relations' color. Warns of the sequence diagrams that mermaid cannot read (not drawn).
 */
export async function withRelations(
  model: C4Model,
  spec: SpecData,
  specRoot: string,
): Promise<{ model: C4Model; pages: SitePage[] }> {
  const files = existsSync(relationTextsDir)
    ? readdirSync(relationTextsDir).filter((file) => file.endsWith(".yaml"))
    : [];
  const overviewRelations = model.relations.filter((relation) => relation.tag === overviewTag);
  const pages: SitePage[] = [];
  const ids: string[] = [];
  for (const file of files.sort()) {
    const slug = file.slice(0, -".yaml".length);
    const texts = parseRelationTexts(readFileSync(join(relationTextsDir, file), "utf8"), `relations/${file}`);
    const entry = spec.entries.find((candidate) => candidate.dir?.replace(/^\d+_/, "") === slug);
    const found = entry?.dir
      ? await relationSpec(specRoot, entry.dir)
      : { sequences: [], unreadSequences: [], classes: [], unreadClasses: [], classCount: 0 };
    for (const unread of found.unreadSequences) {
      console.warn(`relations/${slug} sequences: ${unread.id} is not drawn (${unread.reason})`);
    }
    pages.push(relationPage(slug, entry, overviewRelations, texts, found));
    ids.push(texts.relation);
  }
  return { model: { ...model, relations: colorRelations(model.relations, ids) }, pages };
}
