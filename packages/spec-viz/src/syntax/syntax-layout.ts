import type { SyntaxNode } from "../../extract/syntax-model.ts";
import {
  type BoxKind,
  box,
  choice,
  type Laid,
  loop,
  optional,
  sequence,
  sizes,
  stack,
  type SyntaxShapes,
} from "./syntax-parts.ts";

/** The width of a text in pixels: the label of a box of a kind, or a caption. */
export type Measure = (text: string, kind: BoxKind | "caption") => number;

/** The drawing of a rule: its size and its shapes, the line entering at (0, `line`) and leaving at the right edge. */
export interface SyntaxDrawing extends SyntaxShapes {
  width: number;
  height: number;
  line: number;
  exit: number;
}

/** A part as the drawing shows it: the parts of a rule, and `x (y x)*` as `x` repeated with `y` between two times. */
export type Shape =
  | Exclude<SyntaxNode, { kind: "sequence" | "choice" | "optional" | "repeat" }>
  | { kind: "sequence"; items: Shape[] }
  | { kind: "choice"; options: Shape[] }
  | { kind: "optional"; item: Shape }
  | { kind: "loop"; item: Shape; separator?: Shape };

/** The room at each end of the drawing, for the marks of its start and its end. */
const ends = 8;
const margin = 2;

/**
 * Lays out the right side of a rule within `maxWidth` pixels, as far as it can: a row of parts too wide goes on in
 * rows below one another. The drawing starts with a mark, and ends with one.
 */
export function layoutRule(body: SyntaxNode, measure: Measure, maxWidth: number): SyntaxDrawing {
  const laid = layout(shape(body), measure, maxWidth - 2 * (ends + margin));
  const line = margin + laid.up;
  const exit = line + laid.height;
  const out: SyntaxShapes = { paths: [], boxes: [], arrows: [] };
  const right = margin + ends + laid.width;
  const half = sizes.boxHeight / 4;
  out.paths.push(`M${margin} ${line - half}v${2 * half}M${margin} ${line}h${ends}`);
  out.paths.push(`M${right} ${exit}h${ends}M${right + ends} ${exit - half}v${2 * half}`);
  laid.draw(margin + ends, line, out);
  return { ...out, width: right + ends + margin, height: exit + laid.down + margin, line, exit };
}

/** The node as the drawing shows it (see Shape). */
export function shape(node: SyntaxNode): Shape {
  switch (node.kind) {
    case "sequence": {
      const items = node.items.map(shape);
      const joined: Shape[] = [];
      items.forEach((item, index) => {
        const before = joined.at(-1);
        const separator = before && index > 0 ? separatorOf(before, item) : undefined;
        if (before && separator) joined.splice(-1, 1, { kind: "loop", item: before, separator });
        else joined.push(item);
      });
      return joined.length === 1 ? (joined[0] as Shape) : { kind: "sequence", items: joined };
    }
    case "choice":
      return { kind: "choice", options: node.options.map(shape) };
    case "optional":
      return { kind: "optional", item: shape(node.item) };
    case "repeat": {
      const repeated: Shape = { kind: "loop", item: shape(node.item) };
      return node.min === 1 ? repeated : { kind: "optional", item: repeated };
    }
    default:
      return node;
  }
}

/** `y` when `after` is `(y x)*` and `x` is `before`, as `x (y x)*` is `x` repeated with `y` between two times. */
function separatorOf(before: Shape, after: Shape): Shape | undefined {
  if (after.kind !== "optional" || after.item.kind !== "loop" || after.item.separator) return undefined;
  const repeated = after.item.item;
  if (repeated.kind !== "sequence" || repeated.items.length < 2) return undefined;
  const last = repeated.items.at(-1);
  if (JSON.stringify(last) !== JSON.stringify(before)) return undefined;
  const between = repeated.items.slice(0, -1);
  return between.length === 1 ? between[0] : { kind: "sequence", items: between };
}

/** The shape read from right to left, as the line back of a repeat draws it. */
function backwards(node: Shape): Shape {
  switch (node.kind) {
    case "sequence":
      return { kind: "sequence", items: node.items.map(backwards).reverse() };
    case "choice":
      return { kind: "choice", options: node.options.map(backwards) };
    case "optional":
      return { kind: "optional", item: backwards(node.item) };
    default:
      return node;
  }
}

function layout(node: Shape, measure: Measure, room: number): Laid {
  const { turn } = sizes;
  switch (node.kind) {
    case "word":
      return box("word", node.text, measure(node.text, "word"));
    case "token":
    case "rule": {
      const caption = node.caption === undefined ? undefined : [node.caption, measure(node.caption, "caption")];
      return box(node.kind, node.name, measure(node.name, node.kind), caption as [string, number] | undefined);
    }
    case "choice":
      return choice(node.options.map((option) => layout(option, measure, room - 4 * turn)));
    case "optional":
      return optional(layout(node.item, measure, room - 4 * turn));
    case "loop": {
      const item = layout(node.item, measure, room - 2 * turn);
      return loop(item, node.separator && layout(backwards(node.separator), measure, Number.POSITIVE_INFINITY));
    }
    case "sequence":
      return rows(node.items, measure, room);
  }
}

/**
 * The parts on one row when they fit in `room`, and else in rows below one another, each row as many parts as fit
 * (a part wider than the room on a row of its own).
 */
function rows(items: Shape[], measure: Measure, room: number): Laid {
  const one = sequence(items.map((item) => layout(item, measure, room)));
  if (one.width <= room) return one;
  const inner = room - 2 * sizes.turn;
  const laid = items.map((item) => layout(item, measure, inner));
  const packed: Laid[][] = [];
  let width = 0;
  for (const item of laid) {
    const row = packed.at(-1);
    if (row && width + sizes.gap + item.width <= inner) {
      row.push(item);
      width += sizes.gap + item.width;
    } else {
      packed.push([item]);
      width = item.width;
    }
  }
  return packed.length === 1 ? sequence(laid) : stack(packed.map(sequence));
}
