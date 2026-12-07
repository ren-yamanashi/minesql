import type { TableTexts } from "../c4/texts.ts";
import type { ByteTable } from "../extract/byte-tables.ts";
import type { DocumentLines } from "../extract/model-flows.ts";
import type { ModelDiagram } from "../extract/models.ts";
import { bandGrid } from "../site/band-layout.ts";
import { type PageBand, pageBand } from "../site/bands.ts";

/**
 * The module's band diagrams of models/ (`models`, those of the module), each titled by `titles` and placed at the
 * heading of the first section it is drawn from. Throws, listing every mismatch: a band without a title or a title
 * without a band, a section the module's documents (`documents`) do not have, why a band cannot be drawn (see
 * site/bands.ts), and a link between cells that no line of the bands holds together.
 */
export function moduleBands(
  models: ModelDiagram[],
  titles: Record<string, string> | undefined,
  documents: DocumentLines[],
  tables: ByteTable[],
  layouts: Record<string, TableTexts> | undefined,
  where: string,
): PageBand[] {
  const own = models.filter((model) => model.kind === "band" && model.band);
  const errors = Object.keys(titles ?? {})
    .filter((id) => !own.some((model) => model.id === id))
    .map((id) => `${where} bands: ${id} is not a band of models/`);
  const meanings = Object.fromEntries(Object.entries(layouts ?? {}).map(([id, table]) => [id, table.fields]));
  const bands = own.flatMap((model) => {
    const at = `${where} bands ${model.id}`;
    const title = titles?.[model.id];
    if (title === undefined) {
      errors.push(`${where} bands: no title for ${model.id}`);
      return [];
    }
    const sections = model.from.map(
      (id) =>
        documents.flatMap((document) =>
          document.sections.flatMap((section) =>
            section.id === id ? [{ section, line: document.offset + section.line }] : [],
          ),
        )[0],
    );
    const missing = model.from.filter((_, index) => sections[index] === undefined);
    if (missing.length > 0 || !model.band) {
      errors.push(...missing.map((id) => `${at}: ${id} is not a section of the module's documents`));
      return [];
    }
    const found = sections.flatMap((section) => (section ? [section.section] : []));
    const read = pageBand(model.id, model.band, title, found, tables, meanings, sections[0]?.line ?? 0);
    if ("errors" in read) {
      errors.push(...read.errors.map((error) => `${at}: ${error}`));
      return [];
    }
    const unlaid = new Set(read.band.examples.flatMap((_, example) => bandGrid(read.band, example).errors));
    errors.push(...[...unlaid].map((error) => `${at}: ${error}`));
    return unlaid.size > 0 ? [] : [read.band];
  });
  if (errors.length > 0) throw new Error(`the models cannot be drawn:\n${errors.join("\n")}`);
  return bands;
}
