import type { ModelDiagram } from "../extract/models.ts";
import type { PageFlowGroup, PageNote } from "../site/flows.ts";
import { drawingSection, type OrderScope } from "./drawing-order.ts";
import type { SectionIndex } from "./section-index.ts";

export const insert = "d.md#挿入";
export const wait = "d.md#待ち";
export const cursor = "d.md#カーソル";

export const index: SectionIndex = {
  headings: (document) =>
    document === "d.md"
      ? [
          { id: insert, depth: 3, line: 10 },
          { id: "d.md#重複", depth: 4, line: 15 },
          { id: wait, depth: 3, line: 30 },
          { id: cursor, depth: 3, line: 50 },
        ]
      : [],
  tableSection: () => wait,
  tableLine: () => 0,
  hasTable: (table) => table === "d.md#1",
  holdsTable: () => false,
  sectionAt: () => insert,
};

export const models: ModelDiagram[] = [
  { id: "m/dup.md", module: "m", from: ["d.md#重複", wait], kind: "table", source: "" },
  { id: "m/fk.md", module: "m", from: [insert], kind: "table", source: "" },
  { id: "m/classes.md", module: "m", from: [wait], kind: "classDiagram", source: "" },
];

/** A page of every section of d.md, with no class diagram, no drawing a cell holds and no main flow. */
export const scope: OrderScope = {
  sectionOf: (id) => drawingSection(id, models, index),
  subsections: (section) =>
    section === insert ? [insert, "d.md#重複"] : [wait, cursor, "d.md#重複"].includes(section) ? [section] : [],
  pageSection: () => true,
  classes: [],
  held: new Set(),
  main: [],
};

export const group = (drawings: Partial<PageFlowGroup>): PageFlowGroup => ({ flows: [], ...drawings });
export const drawing = (id: string, at: number) => ({ id, at }) as never;
export const note = (text: string): PageNote => ({ text, children: [] });
