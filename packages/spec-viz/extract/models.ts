import { existsSync, readdirSync, readFileSync } from "node:fs";
import { join } from "node:path";
import { parse } from "yaml";
import { type BandModel, parseBandModel } from "./band-model.ts";
import { unshownDocuments } from "./coverage-sections.ts";
import { loadMermaid } from "./flowchart.ts";
import { parseMarkdown } from "./markdown.ts";

/**
 * The kinds of diagrams a model can be: a mermaid diagram, as the first word of its source says, a tree
 * (`drawing: tree`), a drawing of the site's own parts, as the one key of its YAML says (`links`: see
 * extract/link-model.ts; `band`: see extract/band-model.ts; `ranges`: see extract/range-model.ts; `timeline`: see
 * extract/timeline-model.ts), the items of one drawing that light items of another (`joins`: see extract/join-model.ts),
 * `scenario`: the steps of scenarios in a json block (see scenarios.ts), `syntax`: grammar rules in an ebnf block (see
 * syntax-model.ts), or a table.
 */
export type ModelKind =
  | "classDiagram"
  | "sequenceDiagram"
  | "flowchart"
  | "stateDiagram"
  | "links"
  | "ranges"
  | "timeline"
  | "joins"
  | "tree"
  | "scenario"
  | "syntax"
  | "band"
  | "table";

/** The kinds of drawings a model writes in YAML. */
const yamlKinds = ["links", "band", "ranges", "timeline", "joins"] as const;

/**
 * A diagram the site writes from the text of sections of the specification that have none (`models/<module>/<file>.md`):
 * the sections it is drawn from and its source (mermaid, the YAML of a drawing of the site's own parts, or a table).
 */
export interface ModelDiagram {
  /** `<module>/<file>.md`: the file under models/. */
  id: string;
  module: string;
  /** The ids of the sections (`<document>#<heading>`) whose text the diagram is drawn from. */
  from: string[];
  /**
   * The ids of the sections of the front matter's `from` in documents the site does not show (see unshownDocuments),
   * left out of `from`: the diagram is neither placed in them nor counted as drawn from them, and the notes below it
   * name their parts as they name those of `from`.
   */
  unshownFrom?: string[];
  kind: ModelKind;
  /** The mermaid source, the YAML or json, or the Markdown of the table. */
  source: string;
  /** The tags on the nodes of a tree, keyed by the node's id. */
  tags?: Record<string, string[]>;
  /** The bands of a model of the kind `band`. */
  band?: BandModel;
  /** The names of the states of a state diagram, keyed by their ids, where its sections give them none. */
  states?: Record<string, string>;
  /** The first words of the part of the first section of `from` the diagram is placed at, in place of its heading. */
  at?: string;
  /** The boxes and frames of a flowchart drawn faded, keyed by id, with whose they are (see faded-boxes.ts). */
  outside?: Record<string, string>;
  /** The id of the sequence diagram of the specification a sequence diagram draws in its place. */
  replaces?: string;
}

/**
 * The models of every module: the Markdown files of each directory of `dir` and of the directories under it (those of
 * a part of the storage engine, `storage/<part>/<file>.md`), by their ids.
 */
export function readModels(dir: string): ModelDiagram[] {
  if (!existsSync(dir)) return [];
  return readdirSync(dir, { withFileTypes: true })
    .filter((entry) => entry.isDirectory())
    .flatMap((module) =>
      readdirSync(join(dir, module.name), { recursive: true, encoding: "utf8" })
        .filter((file) => file.endsWith(".md"))
        .sort()
        .map((file) => parseModel(readFileSync(join(dir, module.name, file), "utf8"), `${module.name}/${file}`)),
    );
}

/**
 * Reads a model: front matter in YAML with `from`, the list of the sections, then one ```mermaid block, one ```yaml
 * block with one key that names its kind, one ```json block of scenarios, one ```ebnf block of grammar rules, or one
 * table, and nothing else. A tree has
 * `drawing: tree` and may have `tags`, the lists of the tags on its nodes keyed by the node's id, in its front matter,
 * and is written as a flowchart. A state diagram may have `states` (see ModelDiagram). `at` may place a mermaid
 * diagram or a table at a part of its first section (an item or a paragraph, by its first words) instead of at the
 * section's heading. A flowchart may have `outside` and a sequence diagram `replaces` (see ModelDiagram). The sections of
 * `from` in documents the site does not show are read as `unshownFrom` (see ModelDiagram). Throws when the file is not
 * of this form, or the first section of `from` is of a document the site does not show.
 */
export function parseModel(markdown: string, id: string): ModelDiagram {
  const match = /^---\n([\s\S]*?)\n---\n([\s\S]*)$/.exec(markdown);
  if (!match) throw new Error(`models/${id}: no front matter between lines of ---`);
  const front: unknown = parse(match[1] ?? "");
  const fields: Record<string, unknown> = typeof front === "object" && front !== null ? { ...front } : {};
  const { from, drawing, tags, at, states, outside, replaces } = fields;
  const keys = ["from", "drawing", "tags", "at", "states", "outside", "replaces"];
  const others = Object.keys(fields).filter((key) => !keys.includes(key));
  if (others.length > 0 || !Array.isArray(from) || from.length === 0 || !from.every((s) => typeof s === "string")) {
    throw new Error(`models/${id}: the front matter is not a mapping of from to a list of sections`);
  }
  const unshown = (from as string[]).filter((section) => unshownDocuments.has(section.split("#")[0] ?? ""));
  if (unshown.includes(from[0] as string)) {
    throw new Error(`models/${id}: the first section of from, ${from[0]}, is of a document the site does not show`);
  }
  const tree = drawing === "tree";
  if (drawing !== undefined && !tree) throw new Error(`models/${id}: drawing is not tree`);
  if (tags !== undefined && !tree) throw new Error(`models/${id}: tags are for a tree (drawing: tree)`);
  if (at !== undefined && (typeof at !== "string" || at === "")) throw new Error(`models/${id}: at is not words`);
  if (replaces !== undefined && (typeof replaces !== "string" || replaces === "")) {
    throw new Error(`models/${id}: replaces is not the id of a diagram`);
  }
  const named = stateNames(states, id);
  const boxes = outsideBoxes(outside, id);
  const body = match[2] ?? "";
  const nodes = parseMarkdown(body).children;
  const [block] = nodes;
  const sequence = nodes.length === 1 && block?.type === "code" && block.lang === "mermaid";
  if (replaces !== undefined && (tree || !sequence || mermaidKind(block.value) !== "sequenceDiagram")) {
    throw new Error(`models/${id}: replaces is for a sequence diagram`);
  }
  const [module = ""] = id.split("/");
  const shown = (from as string[]).filter((section) => !unshown.includes(section));
  const drawn = { id, module, from: shown, ...(unshown.length > 0 ? { unshownFrom: unshown } : {}) };
  const placed = { ...drawn, ...(typeof at === "string" ? { at } : {}) };
  const misplaced = `models/${id}: at places a mermaid diagram that is not a class diagram, or a table`;
  const unnamed = `models/${id}: states names the states of no state diagram`;
  const unboxed = `models/${id}: outside names the boxes of no flowchart (a tree is not one)`;
  if (nodes.length === 1 && block?.type === "table" && !tree) {
    if (named) throw new Error(unnamed);
    if (boxes) throw new Error(unboxed);
    const source = body.slice(block.position?.start.offset ?? 0, block.position?.end.offset ?? body.length);
    return { ...placed, kind: "table", source };
  }
  if (nodes.length !== 1 || block?.type !== "code" || !["mermaid", "yaml", "json", "ebnf"].includes(block.lang ?? "")) {
    throw new Error(
      `models/${id}: the text after the front matter is not one mermaid, yaml, json or ebnf block or one table`,
    );
  }
  if (at !== undefined && (tree || block.lang !== "mermaid")) throw new Error(misplaced);
  if (boxes && (tree || block.lang !== "mermaid")) throw new Error(unboxed);
  if (block.lang === "json" || block.lang === "ebnf") {
    if (tree) throw new Error(`models/${id}: a tree is written as a flowchart`);
    const kind = block.lang === "json" ? "scenario" : "syntax";
    return { ...drawn, kind, source: block.value };
  }
  const kind = block.lang === "yaml" ? yamlKind(block.value) : mermaidKind(block.value);
  if (!kind) {
    const kinds =
      block.lang === "yaml"
        ? `YAML with one key of ${yamlKinds.join(", ")}`
        : "a class diagram, sequence diagram, flowchart or state diagram";
    throw new Error(`models/${id}: not ${kinds}`);
  }
  if (tree && kind !== "flowchart") throw new Error(`models/${id}: a tree is written as a flowchart`);
  if (named && kind !== "stateDiagram") throw new Error(unnamed);
  if (boxes && kind !== "flowchart") throw new Error(unboxed);
  if (kind === "band") {
    const band = parseBandModel((parse(block.value) as { band: unknown }).band, `models/${id} band`);
    return { ...drawn, kind, source: block.value, band };
  }
  if (at !== undefined && kind === "classDiagram") throw new Error(misplaced);
  return {
    ...placed,
    kind: tree ? "tree" : kind,
    source: block.value,
    ...(tags === undefined ? {} : { tags: treeTags(tags, id) }),
    ...(named ? { states: named } : {}),
    ...(boxes ? { outside: boxes } : {}),
    ...(typeof replaces === "string" ? { replaces } : {}),
  };
}

function stateNames(value: unknown, id: string): Record<string, string> | undefined {
  if (value === undefined) return undefined;
  const names = typeof value === "object" && value !== null && !Array.isArray(value) ? Object.values(value) : [];
  if (names.length === 0 || !names.every((name) => typeof name === "string")) {
    throw new Error(`models/${id}: states is not a mapping of states to names`);
  }
  return value as Record<string, string>;
}

function outsideBoxes(value: unknown, id: string): Record<string, string> | undefined {
  if (value === undefined) return undefined;
  const whose = typeof value === "object" && value !== null && !Array.isArray(value) ? Object.values(value) : [];
  if (whose.length === 0 || !whose.every((one) => typeof one === "string" && one !== "")) {
    throw new Error(`models/${id}: outside is not a mapping of boxes to whose they are`);
  }
  return value as Record<string, string>;
}

function treeTags(value: unknown, id: string): Record<string, string[]> {
  const lists = typeof value === "object" && value !== null && !Array.isArray(value) ? Object.entries(value) : [];
  const read = lists.filter(
    (entry): entry is [string, string[]] =>
      Array.isArray(entry[1]) && entry[1].length > 0 && entry[1].every((tag) => typeof tag === "string"),
  );
  if (lists.length === 0 || read.length !== lists.length) {
    throw new Error(`models/${id}: tags is not a mapping of nodes to lists of tags`);
  }
  return Object.fromEntries(read);
}

function mermaidKind(source: string): ModelKind | undefined {
  const kind = /^\s*(classDiagram|sequenceDiagram|flowchart|graph|stateDiagram)/.exec(source)?.[1];
  return kind === "graph" ? "flowchart" : (kind as ModelKind | undefined);
}

function yamlKind(source: string): ModelKind | undefined {
  const document: unknown = parse(source);
  const keys = typeof document === "object" && document !== null ? Object.keys(document) : [];
  return yamlKinds.find((kind) => keys.join() === kind);
}

/** The names of the classes of a class diagram, in the order mermaid reads them. Throws when mermaid cannot read it. */
export async function classNames(source: string): Promise<string[]> {
  const mermaid = await loadMermaid();
  const diagram = await mermaid.mermaidAPI.getDiagramFromText(source);
  const db = diagram.db as { getClasses?: () => Map<string, { id: string }> };
  if (diagram.type !== "classDiagram" || !db.getClasses) throw new Error(`not a classDiagram: ${diagram.type}`);
  return [...db.getClasses().values()].map((found) => found.id);
}
