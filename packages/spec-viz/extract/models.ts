import { existsSync, readdirSync, readFileSync } from "node:fs";
import { join } from "node:path";
import { parse } from "yaml";
import { loadMermaid } from "./flowchart.ts";
import { parseMarkdown } from "./markdown.ts";

/**
 * The kinds of diagrams a model can be: a mermaid diagram, as the first word of its source says, or a drawing of the
 * site's own parts, as the one key of its YAML says (`links`: see extract/link-model.ts).
 */
export type ModelKind = "classDiagram" | "sequenceDiagram" | "flowchart" | "stateDiagram" | "links";

/** The kinds of drawings a model writes in YAML. */
const yamlKinds = ["links"] as const;

/**
 * A diagram the site writes from the text of sections of the specification that have none (`models/<module>/<file>.md`):
 * the sections it is drawn from and its source (mermaid, or the YAML of a drawing of the site's own parts).
 */
export interface ModelDiagram {
  /** `<module>/<file>.md`: the file under models/. */
  id: string;
  module: string;
  /** The ids of the sections (`<document>#<heading>`) whose text the diagram is drawn from. */
  from: string[];
  kind: ModelKind;
  source: string;
}

/** The models of every module: the Markdown files of each directory of `dir`, by their ids. */
export function readModels(dir: string): ModelDiagram[] {
  if (!existsSync(dir)) return [];
  return readdirSync(dir, { withFileTypes: true })
    .filter((entry) => entry.isDirectory())
    .flatMap((module) =>
      readdirSync(join(dir, module.name))
        .filter((file) => file.endsWith(".md"))
        .sort()
        .map((file) => parseModel(readFileSync(join(dir, module.name, file), "utf8"), `${module.name}/${file}`)),
    );
}

/**
 * Reads a model: front matter in YAML with `from`, the list of the sections, then one ```mermaid block, or one ```yaml
 * block with one key that names its kind, and nothing else. Throws when the file is not of this form.
 */
export function parseModel(markdown: string, id: string): ModelDiagram {
  const match = /^---\n([\s\S]*?)\n---\n([\s\S]*)$/.exec(markdown);
  if (!match) throw new Error(`models/${id}: no front matter between lines of ---`);
  const front: unknown = parse(match[1] ?? "");
  const keys = typeof front === "object" && front !== null ? Object.keys(front) : [];
  const from: unknown = keys.join() === "from" ? (front as { from: unknown }).from : undefined;
  if (!Array.isArray(from) || from.length === 0 || !from.every((section) => typeof section === "string")) {
    throw new Error(`models/${id}: the front matter is not a mapping of from to a list of sections`);
  }
  const nodes = parseMarkdown(match[2] ?? "").children;
  const [block] = nodes;
  if (nodes.length !== 1 || block?.type !== "code" || (block.lang !== "mermaid" && block.lang !== "yaml")) {
    throw new Error(`models/${id}: the text after the front matter is not one mermaid or yaml block`);
  }
  const kind = block.lang === "yaml" ? yamlKind(block.value) : mermaidKind(block.value);
  if (!kind) {
    const kinds =
      block.lang === "yaml"
        ? `YAML with one key of ${yamlKinds.join(", ")}`
        : "a class diagram, sequence diagram, flowchart or state diagram";
    throw new Error(`models/${id}: not ${kinds}`);
  }
  const [module = ""] = id.split("/");
  return { id, module, from: from as string[], kind, source: block.value };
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
