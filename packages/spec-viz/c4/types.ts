import type { FlowDirection } from "../extract/types.ts";
import type { ElementSize } from "./title-size.ts";

/**
 * - actor: a person outside the system (C4 Person)
 * - system: the software system the overview's outer subgraph draws
 * - container: a module (C4 Container)
 * - component: a part of a module (C4 Component)
 * - grouping: a subgraph that only groups parts (neither a module nor a listed part)
 * - external: a vertex the specification draws without saying whose part it is
 */
export type ElementKind = "actor" | "system" | "container" | "component" | "grouping" | "external";

export interface C4Element {
  /** Dot-separated ids from the top of the model (`server.conn.s`). */
  fqn: string;
  kind: ElementKind;
  title: string;
  /** Markdown. */
  description?: string;
  shape?: "cylinder";
  /** The name of a color of the specification block (a module's color). */
  color?: string;
}

export interface C4Relation {
  /** Unique in the relation's view: the texts (texts/<view>.yaml) are keyed by it. */
  id: string;
  source: string;
  target: string;
  title?: string;
  /** A round trip drawn as one relation with arrowheads at both ends (see round-trips.ts). */
  bidirectional?: true;
  /** Laid out from the target to the source, with the arrowhead still at the target (see backward.ts). */
  laidOutBackward?: true;
  /** Drawn as a solid line in this LikeC4 color (its own, or a name of the specification block) instead of dashed gray. */
  color?: string;
  /** The view the relation is drawn in: each view shows only the relations of its own diagram. */
  tag: string;
}

export interface ViewInclude {
  fqn: string;
  /** Overrides of the element's title and description in this view. */
  title?: string;
  description?: string;
  /** The size the view draws the element at instead of the one its title needs: the element a page is about. */
  size?: ElementSize;
  /**
   * The LikeC4 color of an element the view draws faded with a smaller title: an element outside the page's module,
   * which the module only exchanges with.
   */
  faded?: string;
  /** The view the element's box opens in this view, in place of the view scoped to the element (see opened-by.ts). */
  navigateTo?: string;
}

export interface C4View {
  id: string;
  /** The element the view is scoped to (`view <id> of <fqn>`): clicking the element opens the view. */
  of?: string;
  title: string;
  /** The page whose texts the view is drawn with (texts/<page>.yaml); the view's own id when undefined. */
  page?: string;
  /** The direction of the specification's flowchart (top to bottom when it has none). */
  direction: FlowDirection;
  tag: string;
  include: ViewInclude[];
}

export interface C4Model {
  /** Color names to hex values. */
  colors: Record<string, string>;
  /** Parents before their children. */
  elements: C4Element[];
  relations: C4Relation[];
  views: C4View[];
}
