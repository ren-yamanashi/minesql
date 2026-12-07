import { parse } from "yaml";
import { parseBandModel } from "../extract/band-model.ts";
import type { ByteTable } from "../extract/byte-tables.ts";
import { coverageSections } from "../extract/coverage-sections.ts";
import type { PageBandCell, PageBandRow } from "./band-cells.ts";
import { type PageBand, pageBand } from "./bands.ts";

/**
 * The bands a model's YAML (the value of `band:`) draws from the first section of `markdown` (`m/a.md`) and the byte
 * tables `tables`. Throws, listing why, when they cannot be drawn.
 */
export function bandOfYaml(yaml: string, markdown = "# 題\n\n## 節\n\n- なし\n", tables: ByteTable[] = []): PageBand {
  const sections = coverageSections(markdown, "m/a.md").sections.slice(0, 1);
  const read = pageBand("m/band.md", parseBandModel(parse(yaml), "band"), "帯", sections, tables, {}, 0);
  if ("errors" in read) throw new Error(read.errors.join("\n"));
  return read.band;
}

/** A cell of `size` units (a text size when a text) with nothing else on it, then the fields of `more`. */
export function bandCell(name: string, size: number | string = 1, more: Partial<PageBandCell> = {}): PageBandCell {
  return {
    name,
    ...(typeof size === "number" ? { size } : {}),
    sizeText: String(size),
    pale: false,
    dashed: false,
    repeat: false,
    ...more,
  };
}

/** A band of cells of one unit each, named by `names`. */
export function bandRow(names: string[], more: Partial<PageBandRow> = {}): PageBandRow {
  return { cells: names.map((name) => bandCell(name)), ...more };
}

/** A diagram of bands of bytes with one example that puts nothing on them, then the fields of `more`. */
export function pageBandOf(rows: PageBandRow[], more: Partial<PageBand> = {}): PageBand {
  return {
    id: "m/band.md",
    title: "帯",
    at: 0,
    unit: "byte",
    edges: false,
    rows,
    kinds: [],
    brackets: [],
    links: [],
    examples: [{ values: {}, lit: [], brackets: [], links: [] }],
    above: [],
    ...more,
  };
}
