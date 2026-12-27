export type Cell = { text: string; size: number; kind: "record" | "moved" | "deleted" | "free" };

/**
 * The cells of a node from a short text: `10` is a record, `+25` the one the figure is about, `-20` one with a
 * delete mark, `_` free space, and `:2` after a cell its size.
 */
export function cellsOf(text: string): Cell[] {
  return text.split(" ").map((word) => {
    const [name, size = "1"] = word.split(":");
    if (name === "_") return { text: "", size: Number(size), kind: "free" };
    if (name.startsWith("+")) return { text: name.slice(1), size: Number(size), kind: "moved" };
    if (name.startsWith("-")) return { text: name.slice(1), size: Number(size), kind: "deleted" };
    return { text: name, size: Number(size), kind: "record" };
  });
}
