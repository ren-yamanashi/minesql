/** How a vertex is drawn: `[( )]` is a cylinder, `{ }` a decision, everything else a box. */
export type FlowShape = "box" | "cylinder" | "diamond";

export interface FlowVertex {
  id: string;
  /** The label as written, line breaks as `<br>`. */
  label: string;
  shape: FlowShape;
}

export interface FlowEdge {
  from: string;
  to: string;
  label?: string;
}

export interface FlowSubgraph {
  id: string;
  label: string;
  /** The ids of the vertices and subgraphs directly inside it. */
  members: string[];
}

/** The direction of a flowchart (`TD` is `TB`). */
export type FlowDirection = "TB" | "BT" | "LR" | "RL";

/** A mermaid flowchart of the specification. */
export interface Flowchart {
  direction: FlowDirection;
  vertices: FlowVertex[];
  edges: FlowEdge[];
  subgraphs: FlowSubgraph[];
}

/** A row of the module table of the specification's README. */
export interface ModuleEntry {
  name: string;
  /** The 役割 cell, as Markdown (`<br/>` as newlines). */
  description: string;
  /** The directory the 仕様 cell names, by a link (`[002_connection/](…)`) or as code (`` `009_optimizer/` ``). */
  dir: string | undefined;
}

/** A part of a module, with what the specification says about it. */
export interface Part {
  name: string;
  /** Markdown. */
  description: string;
}

/** A module the overview shows, with its parts. */
export interface ModuleSpec {
  entry: ModuleEntry;
  /** The page's path segment, the directory without its number (`002_connection` → `connection`). */
  slug: string;
  /** The id of the overview's vertex or subgraph that stands for the module. */
  overviewId: string;
  /** The documents the parts and the diagrams are taken from, relative to docs/specification. */
  sources: string[];
  /**
   * The documents of a page of a document at the specification's root (see extract/across-documents.ts), read in place
   * of those of `entry.dir`: such a document has no directory of its own.
   */
  documents?: string[];
  /** The parts listed in the documents (the 構成要素 list, or the storage engine's parts). */
  parts: Part[];
  /** The diagram of the parts; undefined when the specification lists the parts without one. */
  flowchart?: Flowchart;
  /** The heading the specification gives `flowchart`, when it gives one (the title of the diagram's view). */
  flowchartTitle?: string;
  /** The diagrams of the parts after `flowchart`, each drawn below it under its title. */
  moreFlowcharts?: TitledFlowchart[];
}

export interface TitledFlowchart {
  title: string;
  flowchart: Flowchart;
  /** The parts the diagram's own document lists, when it is not the module's first; else the module's `parts`. */
  parts?: Part[];
  /** The document the diagram is in, relative to docs/specification, when it is one of a module's documents. */
  document?: string;
  /** The storage engine's part whose inside the diagram draws (the 構成要素 diagram of a document of the part). */
  part?: string;
}

export interface SpecData {
  entries: ModuleEntry[];
  overview: Flowchart;
  /** In the order of the module table. */
  modules: ModuleSpec[];
}
