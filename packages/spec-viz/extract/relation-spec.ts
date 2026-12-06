import { readdirSync, readFileSync } from "node:fs";
import { join } from "node:path";
import { type ClassDiagramSource, classDiagramCount, documentClassDiagrams } from "./class-diagrams.ts";
import { directoryDocuments } from "./module-tables.ts";
import type { UnreadFlow } from "./process-flows.ts";
import { documentSequences, type ProcessSequence } from "./sequences.ts";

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
}

/** The sequence diagrams and the classDiagrams of the documents of the directory `dir` and of its `reference/`. */
export async function relationSpec(specRoot: string, dir: string): Promise<RelationSpec> {
  const spec: RelationSpec = { sequences: [], unreadSequences: [], classes: [], unreadClasses: [], classCount: 0 };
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
  return spec;
}
