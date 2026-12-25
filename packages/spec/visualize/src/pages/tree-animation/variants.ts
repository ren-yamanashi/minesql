import type { Variant } from "../../variant/variant";
import type { MarkStyle } from "./tree-view";

export const VIEWS: readonly Variant<"side" | "below" | "strip">[] = [
  { name: "side", label: "木の横に全段" },
  { name: "below", label: "木の下に今の段" },
  { name: "strip", label: "全段の木を並べる" },
];

export const MARKS: readonly Variant<MarkStyle>[] = [
  { name: "trace", label: "色と、変わる前の跡" },
  { name: "color", label: "色だけ" },
];

/** Milliseconds from one step to the next. */
export const SPEEDS: readonly Variant<"3000" | "1500" | "5000">[] = [
  { name: "3000", label: "3 秒" },
  { name: "1500", label: "1.5 秒" },
  { name: "5000", label: "5 秒" },
];
