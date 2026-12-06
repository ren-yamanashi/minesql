/** A node or a subgraph of a diagram, with the text its ❔ shows. */
export interface DiagramNode {
  /** The mermaid id, or a generated one when the diagram has no mermaid. */
  id: string;
  /** The label as written in the specification (may contain `<br/>`). */
  label: string;
  kind: "node" | "cluster";
  /** Lines of the explanation taken from the specification; empty when the specification has none for this node. */
  description: string[];
}

export interface Diagram {
  /** The mermaid source; undefined when the specification has only a list of the parts (no relations). */
  mermaid?: string;
  nodes: DiagramNode[];
}

/** The second level: the parts of one module. */
export interface ModuleView {
  /** The module's name in the module table of the specification's README. */
  name: string;
  /** The module's directory, relative to docs/specification (e.g. `002_connection`). */
  dir: string;
  /** The documents the parts are taken from, relative to docs/specification. */
  sources: string[];
  diagram: Diagram;
}

export interface SpecData {
  overview: Diagram;
  /** Module views keyed by the id of the overview node they open from. */
  modules: Record<string, ModuleView>;
}
