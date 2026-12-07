import type { ScenarioSet } from "../../extract/scenarios.ts";
import { fill, type UiTexts } from "../../site/ui-texts.ts";
import { stateAt } from "./walk.ts";

/** Markdown without its code spans' backticks, for a screen reader. */
export const plain = (markdown: string): string => markdown.replaceAll("`", "");

/** The state as a screen reader reads it, in the words of the way it is drawn. */
export function stateText(
  set: ScenarioSet,
  state: ScenarioSet["scenarios"][number]["start"],
  words: UiTexts["scenarios"],
) {
  const { top, bottom, empty } = set.words;
  const blocks = [...state]
    .reverse()
    .map((block) =>
      block.label ? fill(words.block, { label: plain(block.label), status: block.status }) : block.status,
    );
  const stack = fill(words.stack, { top, bottom });
  return fill(words.blocks, { stack, blocks: blocks.length > 0 ? blocks.join(", ") : empty });
}

/**
 * What a screen reader says when the playback of the scenario moves to `at`: where it stands (`status`), what happens
 * at the step and what comes back, and the state after it. Nothing before the first step.
 */
export function stepAnnouncement(
  set: ScenarioSet,
  scenario: number,
  at: number,
  status: string,
  words: UiTexts["scenarios"],
): string {
  const played = set.scenarios[scenario];
  const step = played?.steps[at - 1];
  if (!played || !step) return status;
  const happened = fill(words.announce, { status, action: plain(step.action) });
  const text = step.result ? fill(words.result, { text: happened, result: plain(step.result) }) : happened;
  return fill(words.state, { text, state: stateText(set, stateAt(played, at), words) });
}
