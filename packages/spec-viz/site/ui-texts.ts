import { parse } from "yaml";

const keys = {
  scheme: ["dark", "light"],
  playback: [
    "play",
    "replay",
    "pause",
    "back",
    "forward",
    "controls",
    "options",
    "choose",
    "chooseStart",
    "waiting",
    "message",
    "process",
    "ended",
    "skip",
    "blocks",
    "sequence",
    "flowchart",
    "open",
    "letter",
    "close",
    "failed",
    "restart",
    "opensPage",
  ],
  states: [
    "diagram",
    "guide",
    "current",
    "ended",
    "choose",
    "named",
    "meaning",
    "states",
    "transitions",
    "line",
    "labelled",
    "initial",
    "final",
    "notes",
    "note",
  ],
  flows: ["heading", "hint", "across"],
  layouts: ["heading", "hint", "continued", "shrunk", "offset", "size", "separator"],
  chrome: ["overview", "diagram", "pages", "modules", "across", "skip", "title", "child"],
  sidebar: ["open", "close"],
  announce: ["vertex", "message", "note"],
  figure: ["flowchart", "sequence", "classDiagram", "classDiagrams", "stateDiagram"],
  diagram: ["element", "line", "elements", "lines", "described", "opensView", "forward", "both", "opensRelation"],
  flowchart: ["steps", "arrows", "arrow", "labelled"],
  choices: ["guide", "table", "result", "clear"],
  tables: ["filter", "kept", "none"],
  classes: ["class", "described"],
  intervals: ["diagram", "hint", "stages", "repeat", "limits", "span", "point", "limit"],
  links: ["diagram", "hint", "lines", "line", "labelled", "alone", "chosen", "separator"],
  ranges: ["diagram", "rows", "box", "bar", "point", "brackets", "bracket"],
  timeline: [
    "diagram",
    "figure",
    "hint",
    "event",
    "end",
    "announce",
    "sent",
    "received",
    "noted",
    "flow",
    "message",
    "note",
    "ends",
  ],
  trees: ["diagram", "hint"],
  syntax: [
    "diagram",
    "hint",
    "legendWord",
    "legendToken",
    "legendRule",
    "legendJump",
    "oneOf",
    "inOrder",
    "optional",
    "repeat",
    "between",
    "word",
    "token",
    "rule",
    "jump",
    "back",
  ],
  joins: ["overview", "steps", "rows", "nodes", "on", "marked", "show", "showName"],
  references: ["pages"],
  claims: ["hint", "filter", "all", "found", "none", "clear", "newTab"],
  scenarios: [
    "hint",
    "choose",
    "figure",
    "scenarios",
    "steps",
    "start",
    "step",
    "announce",
    "result",
    "state",
    "stack",
    "blocks",
    "block",
    "boxRow",
    "box",
    "row",
    "list",
    "items",
    "count",
    "value",
  ],
  bands: [
    "diagram",
    "hint",
    "example",
    "result",
    "legend",
    "rows",
    "row",
    "cell",
    "size",
    "values",
    "pale",
    "dashed",
    "repeat",
    "lit",
    "marks",
    "mark",
    "links",
    "link",
  ],
  compare: ["choose"],
  matrix: ["hint", "mark"],
  support: ["hint", "legend", "counts", "mark", "feature", "yes", "no", "part", "source"],
} as const;

type Group = keyof typeof keys;

/** The words of the parts every page shares (`texts/ui/controls.yaml`), by group and key. */
export type UiTexts = { [G in Group]: Record<(typeof keys)[G][number], string> };

/** Reads the shared words; throws when a group or a key is missing, unknown or not a text. */
export function parseUiTexts(yaml: string, where: string): UiTexts {
  const document: unknown = parse(yaml);
  if (typeof document !== "object" || document === null) throw new Error(`${where}: not a mapping`);
  const groups = document as Record<string, unknown>;
  const errors = Object.keys(groups)
    .filter((group) => !(group in keys))
    .map((group) => `${where}: unknown group ${group}`);
  const read = Object.fromEntries(
    (Object.keys(keys) as Group[]).map((group) => {
      const entries = (groups[group] ?? {}) as Record<string, unknown>;
      const allowed: readonly string[] = keys[group];
      errors.push(
        ...allowed
          .filter((key) => typeof entries[key] !== "string")
          .map((key) => `${where} ${group}: no text for ${key}`),
        ...Object.keys(entries)
          .filter((key) => !allowed.includes(key))
          .map((key) => `${where} ${group}: unknown key ${key}`),
      );
      return [group, entries];
    }),
  );
  if (errors.length > 0) throw new Error(errors.join("\n"));
  return read as UiTexts;
}

/** The text with each `{name}` replaced with the value of `name`. */
export function fill(text: string, values: Record<string, string | number>): string {
  return text.replace(/\{(\w+)\}/g, (whole, name: string) => (name in values ? String(values[name]) : whole));
}
