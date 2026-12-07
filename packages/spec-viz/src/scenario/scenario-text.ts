import type { ScenarioBox, StateValues } from "../../extract/scenario-box.ts";
import type { BoxesState, BoxesWords } from "../../extract/scenario-boxes.ts";
import { isRun, type ListItem, type ListState, type ListWords } from "../../extract/scenario-list.ts";
import type { StackBlock } from "../../extract/scenario-stack.ts";
import type { Scenario, ScenarioSet } from "../../extract/scenarios.ts";
import { fill, type UiTexts } from "../../site/ui-texts.ts";
import { listParts } from "./list-layout.ts";
import { stateAt } from "./walk.ts";

/** Markdown without its code spans' backticks, for a screen reader. */
export const plain = (markdown: string): string => markdown.replaceAll("`", "");

type Words = UiTexts["scenarios"];
type ScenarioState = ScenarioSet["scenarios"][number]["start"];

/** The state as a screen reader reads it, in the words of the way it is drawn. */
export function stateText(set: ScenarioSet, state: ScenarioState, words: Words) {
  if (set.draw === "boxes") return boxesText(state as BoxesState, set.words, words);
  if (set.draw === "list") return listText(state as ListState, set.words, words);
  const { top, bottom, empty } = set.words;
  const blocks = [...(state as StackBlock[])]
    .reverse()
    .map((block) =>
      block.label ? fill(words.block, { label: plain(block.label), status: block.status }) : block.status,
    );
  const stack = fill(words.stack, { top, bottom });
  return fill(words.blocks, { stack, blocks: blocks.length > 0 ? blocks.join(", ") : empty });
}

const boxText = (box: ScenarioBox, words: Words) =>
  box.tags ? fill(words.box, { name: plain(box.name), tags: box.tags.map(plain).join(", ") }) : plain(box.name);

/** What `count` items in the unit are called, as the drawing writes it too. */
export const countText = (count: number, unit: string, words: Words) => fill(words.count, { count, unit });

function withValues(text: string, values: StateValues | undefined, words: Words): string {
  if (!values) return text;
  const read = Object.entries(values).map(([name, value]) => fill(words.value, { name, value: plain(value) }));
  return `${text}. ${read.join(", ")}`;
}

/** Rows of boxes, row by row, each box with its tags, then the values. */
function boxesText(state: BoxesState, own: BoxesWords, words: Words): string {
  const rows = state.rows.map((row) => {
    const boxes = row.boxes.length > 0 ? row.boxes.map((box) => boxText(box, words)).join(", ") : (own.empty ?? "");
    return row.name ? fill(words.row, { row: row.name, boxes }) : boxes;
  });
  return withValues(rows.join("; "), state.values, words);
}

/** A list from its head, part by part (each with its name and length where the words have them), then the values. */
function listText(state: ListState, own: ListWords, words: Words): string {
  const item = (found: ListItem) =>
    isRun(found) ? countText(found.count, own.unit ?? "", words) : boxText(found, words);
  const read = listParts(state, own).map((part) => {
    const length = own.unit === undefined ? undefined : countText(part.length, own.unit, words);
    const label = [part.name, length].filter((text) => text !== undefined).join(" ");
    const text = part.items.map(item).join(", ");
    return label ? `${label}: ${text}` : text;
  });
  const items = state.items.length === 0 ? (own.empty ?? "") : read.join(`, ${own.divider ?? ""}, `);
  const list = fill(words.list, { head: own.head, tail: own.tail });
  return withValues(fill(words.items, { list, items }), state.values, words);
}

/**
 * What a screen reader says when the playback of the scenario moves to `at`: where it stands (`status`), what happens
 * at the step and what comes back, and the state after it. Nothing before the first step.
 */
export function stepAnnouncement(set: ScenarioSet, scenario: number, at: number, status: string, words: Words): string {
  const played: Scenario<ScenarioState> | undefined = set.scenarios[scenario];
  const step = played?.steps[at - 1];
  if (!played || !step) return status;
  const happened = fill(words.announce, { status, action: plain(step.action) });
  const text = step.result ? fill(words.result, { text: happened, result: plain(step.result) }) : happened;
  return fill(words.state, { text, state: stateText(set, stateAt(played, at), words) });
}
