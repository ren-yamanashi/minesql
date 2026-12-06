import { existsSync, readdirSync, readFileSync } from "node:fs";
import { join } from "node:path";
import type { Code, Root, Table } from "mdast";
import { type ByteTable, byteTableIds, documentTables } from "./byte-tables.ts";
import { type ClassDiagramSource, classDiagramCount, documentClassDiagrams } from "./class-diagrams.ts";
import { parseMarkdown } from "./markdown.ts";
import { directoryDocuments } from "./module-tables.ts";
import type { UnreadFlow } from "./process-flows.ts";
import { documentSequences, type ProcessSequence } from "./sequences.ts";
import { moduleDocuments } from "./spec-data.ts";
import { diagramIds, documentSections, type SpecSection } from "./spec-sections.ts";

/** A document the page shows sections of, read into a tree, with the parts of the tree the page draws its own way. */
export interface ShownDocument {
  document: string;
  root: Root;
  sections: SpecSection[];
  /** The byte tables of the tree, as `documentTables` reads them. */
  tables: Map<Table, ByteTable>;
  /** The ids of the sequence diagrams and classDiagrams of the tree. */
  diagrams: Map<Code, string>;
}

/** The specification of a relation: the documents of its directory (`001_protocol`). */
export interface RelationSpec {
  /** The sequence diagrams of the documents; `at` orders them as the documents write them, read one by one. */
  sequences: ProcessSequence[];
  unreadSequences: UnreadFlow[];
  /** The classDiagrams of the documents, in the order written. */
  classes: ClassDiagramSource[];
  unreadClasses: UnreadFlow[];
  /** The classDiagrams of every Markdown file under the directory, counted from their lines. */
  classCount: number;
  /** The README of the directory, then the documents it lists (not `reference/`). */
  shown: ShownDocument[];
}

/** The sequence diagrams and the classDiagrams of the documents of the directory `dir` and of its `reference/`. */
export async function relationSpec(specRoot: string, dir: string): Promise<RelationSpec> {
  const spec: RelationSpec = {
    sequences: [],
    unreadSequences: [],
    classes: [],
    unreadClasses: [],
    classCount: 0,
    shown: [],
  };
  let lines = 0;
  for (const document of directoryDocuments(specRoot, dir)) {
    const markdown = readFileSync(join(specRoot, document), "utf8");
    const drawn = await documentSequences(markdown, document);
    spec.sequences.push(...drawn.sequences.map((sequence) => ({ ...sequence, at: lines + sequence.at })));
    spec.unreadSequences.push(...drawn.unread);
    const classes = await documentClassDiagrams(markdown, document);
    spec.classes.push(...classes.diagrams);
    spec.unreadClasses.push(...classes.unread);
    lines += markdown.split("\n").length;
  }
  spec.classCount = readdirSync(join(specRoot, dir), { recursive: true })
    .map(String)
    .filter((file) => file.endsWith(".md"))
    .reduce((count, file) => count + classDiagramCount(readFileSync(join(specRoot, dir, file), "utf8")), 0);
  const readme = existsSync(join(specRoot, dir, "README.md")) ? [`${dir}/README.md`] : [];
  for (const document of [...readme, ...moduleDocuments(join(specRoot, dir)).map((file) => `${dir}/${file}`)]) {
    spec.shown.push(shownDocument(readFileSync(join(specRoot, document), "utf8"), document));
  }
  return spec;
}

function shownDocument(markdown: string, document: string): ShownDocument {
  const root = parseMarkdown(markdown);
  const byId = new Map(documentTables(markdown, document).tables.map((table) => [table.id, table]));
  const tables = new Map(
    [...byteTableIds(root, document)].flatMap(([node, id]) => {
      const table = byId.get(id);
      return table ? [[node, table] as const] : [];
    }),
  );
  return { document, root, sections: documentSections(root, document), tables, diagrams: diagramIds(root, document) };
}
