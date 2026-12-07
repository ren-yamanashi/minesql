/** The size of the drawing's parts, in pixels. */
export const sizes = {
  /** The radius of a turn of a line. */
  turn: 8,
  /** The line between two parts one after another. */
  gap: 12,
  /** The room between parts above and below each other. */
  apart: 8,
  /** The room between the line back from the end of a row and the parts of the next row. */
  wrap: 14,
  boxHeight: 26,
  boxPadding: 10,
  /** The room a caption takes above its box. */
  caption: 16,
  /** The room the arrow on a line back takes on each side of it. */
  arrow: 12,
} as const;

/** What a box holds: a word or a symbol written as it is, a kind of token, or a rule. */
export type BoxKind = "word" | "token" | "rule";

/** A box, by its top left corner. */
export interface SyntaxBox {
  x: number;
  y: number;
  width: number;
  kind: BoxKind;
  text: string;
  caption?: string;
}

/** What the drawing of a rule is made of: the lines, the boxes, and the arrows on the lines that go back (pointing left). */
export interface SyntaxShapes {
  paths: string[];
  boxes: SyntaxBox[];
  arrows: { x: number; y: number }[];
}

/**
 * A part laid out: its width, the room it takes above the line it enters on (`up`) and below the line it leaves on
 * (`down`), and how far below its entry it leaves (`height`, more than 0 when its rows wrap). `draw` adds its shapes,
 * entering at (x, y) and leaving at (x + width, y + height).
 */
export interface Laid {
  width: number;
  up: number;
  down: number;
  height: number;
  draw: (x: number, y: number, out: SyntaxShapes) => void;
}

const { turn: r, gap, apart, wrap, boxHeight, boxPadding, caption: captionRoom, arrow } = sizes;

/** A box of `textWidth` (and a caption of `captionWidth` above it), on the line through its middle. */
export function box(kind: BoxKind, text: string, textWidth: number, caption?: [string, number]): Laid {
  const width = Math.max(textWidth, caption?.[1] ?? 0) + 2 * boxPadding;
  return {
    width,
    up: boxHeight / 2 + (caption ? captionRoom : 0),
    down: boxHeight / 2,
    height: 0,
    draw: (x, y, out) => {
      const drawn = { x, y: y - boxHeight / 2, width, kind, text };
      out.boxes.push(caption ? { ...drawn, caption: caption[0] } : drawn);
    },
  };
}

/** Parts one after another on one row, joined by lines. */
export function sequence(items: Laid[]): Laid {
  let top = 0;
  let bottom = 0;
  let at = 0;
  for (const item of items) {
    top = Math.max(top, item.up - at);
    at += item.height;
    bottom = Math.max(bottom, at + item.down);
  }
  return {
    width: items.reduce((sum, item) => sum + item.width, 0) + gap * Math.max(items.length - 1, 0),
    up: top,
    down: bottom - at,
    height: at,
    draw: (x, y, out) => {
      let cx = x;
      let cy = y;
      items.forEach((item, index) => {
        if (index > 0) {
          out.paths.push(`M${cx} ${cy}h${gap}`);
          cx += gap;
        }
        item.draw(cx, cy, out);
        cx += item.width;
        cy += item.height;
      });
    },
  };
}

/** Alternatives, the first on the line and the others below it, each line turning down from the entry and back up. */
export function choice(options: Laid[]): Laid {
  const [first, ...others] = options as [Laid, ...Laid[]];
  const width = Math.max(...options.map((option) => option.width)) + 4 * r;
  const tops: number[] = [0];
  let bottom = first.height + first.down;
  for (const option of others) {
    const top = bottom + apart + option.up;
    tops.push(top);
    bottom = top + option.height + option.down;
  }
  return {
    width,
    up: first.up,
    down: bottom - first.height,
    height: first.height,
    draw: (x, y, out) => {
      const exit = y + first.height;
      options.forEach((option, index) => {
        const top = y + (tops[index] ?? 0);
        const end = top + option.height;
        if (index === 0) out.paths.push(`M${x} ${y}h${2 * r}`);
        else out.paths.push(`M${x} ${y}a${r} ${r} 0 0 1 ${r} ${r}V${top - r}a${r} ${r} 0 0 0 ${r} ${r}`);
        option.draw(x + 2 * r, top, out);
        const after = `M${x + 2 * r + option.width} ${end}H${x + width - (index === 0 ? 0 : 2 * r)}`;
        out.paths.push(
          index === 0 ? after : `${after}a${r} ${r} 0 0 0 ${r} ${-r}V${exit + r}a${r} ${r} 0 0 1 ${r} ${-r}`,
        );
      });
    },
  };
}

/** A part that may be left out: a line above it goes around it. */
export function optional(item: Laid): Laid {
  const width = item.width + 4 * r;
  const above = Math.max(item.up + apart, 2 * r);
  return {
    width,
    up: above,
    down: item.down,
    height: item.height,
    draw: (x, y, out) => {
      const exit = y + item.height;
      out.paths.push(`M${x} ${y}h${2 * r}`, `M${x + 2 * r + item.width} ${exit}H${x + width}`);
      out.paths.push(
        `M${x} ${y}a${r} ${r} 0 0 0 ${r} ${-r}V${y - above + r}a${r} ${r} 0 0 1 ${r} ${-r}` +
          `H${x + width - 2 * r}a${r} ${r} 0 0 1 ${r} ${r}V${exit - r}a${r} ${r} 0 0 0 ${r} ${r}`,
      );
      item.draw(x + 2 * r, y, out);
    },
  };
}

/**
 * A part repeated one or more times: a line below it goes back from its exit to its entry, through `separator` (what
 * comes between two times) when there is one, with an arrow pointing back.
 */
export function loop(item: Laid, separator?: Laid): Laid {
  const inner = Math.max(item.width, (separator?.width ?? 0) + 2 * arrow);
  const width = inner + 2 * r;
  const below = Math.max(item.down + apart + (separator?.up ?? 0), 2 * r);
  return {
    width,
    up: item.up,
    down: below + (separator?.down ?? 0),
    height: item.height,
    draw: (x, y, out) => {
      const exit = y + item.height;
      const back = exit + below;
      out.paths.push(`M${x} ${y}h${r}`, `M${x + r + item.width} ${exit}H${x + width}`);
      out.paths.push(
        `M${x + r + inner} ${exit}a${r} ${r} 0 0 1 ${r} ${r}V${back - r}a${r} ${r} 0 0 1 ${-r} ${r}` +
          `H${x + r}a${r} ${r} 0 0 1 ${-r} ${-r}V${y + r}a${r} ${r} 0 0 1 ${r} ${-r}`,
      );
      item.draw(x + r, y, out);
      const start = x + r + (inner - (separator?.width ?? 0)) / 2;
      separator?.draw(start, back, out);
      out.arrows.push({ x: (start + (separator?.width ?? 0) + x + r + inner) / 2, y: back });
    },
  };
}

/**
 * Rows of parts that go on below one another: the line leaves the end of a row, turns down and runs back under it to
 * the start of the next row.
 */
export function stack(rows: Laid[]): Laid {
  const inner = Math.max(...rows.map((row) => row.width));
  const tops: number[] = [];
  const backs: number[] = [];
  let at = 0;
  rows.forEach((row, index) => {
    if (index > 0) {
      const before = rows[index - 1] as Laid;
      const back = at + before.height + Math.max(before.down + wrap, 2 * r);
      backs.push(back);
      at = back + Math.max(wrap + row.up, 2 * r);
    }
    tops.push(at);
  });
  const last = rows.at(-1) as Laid;
  const height = at + last.height;
  return {
    width: inner + 2 * r,
    up: rows[0]?.up ?? 0,
    down: last.down,
    height,
    draw: (x, y, out) => {
      out.paths.push(`M${x} ${y}h${r}`);
      rows.forEach((row, index) => {
        const top = y + (tops[index] ?? 0);
        row.draw(x + r, top, out);
        const end = `M${x + r + row.width} ${top + row.height}`;
        if (index === rows.length - 1) {
          out.paths.push(`${end}H${x + inner + 2 * r}`);
          return;
        }
        const back = y + (backs[index] ?? 0);
        const next = y + (tops[index + 1] ?? 0);
        out.paths.push(
          `${end}H${x + r + inner}a${r} ${r} 0 0 1 ${r} ${r}V${back - r}a${r} ${r} 0 0 1 ${-r} ${r}` +
            `H${x + r}a${r} ${r} 0 0 0 ${-r} ${r}V${next - r}a${r} ${r} 0 0 0 ${r} ${r}`,
        );
      });
    },
  };
}
