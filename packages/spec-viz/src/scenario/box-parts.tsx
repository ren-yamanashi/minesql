import { boxId, type ScenarioBox, type StateValues } from "../../extract/scenario-box.ts";
import type { BoxChanges } from "../../site/box-changes.ts";
import { InlineText } from "../relation/spec-markdown.tsx";
import { Decor } from "../ui/decor.tsx";

/** The words of the marks of a box a step added, removed and moved. */
export interface ChangeWords {
  added?: string;
  removed?: string;
  moved?: string;
}

/**
 * A box of a row or a list after a step: the word of what the step did to it (added, moved), its name and its tags,
 * with an arrow before the name the step gave it and before the tags it added.
 */
export function BoxItem({ box, changes, words }: { box: ScenarioBox; changes: BoxChanges; words: ChangeWords }) {
  const id = boxId(box);
  const mark = changes.added.includes(id) ? words.added : changes.moved.includes(id) ? words.moved : undefined;
  const renamed = changes.renamed.includes(id);
  const newTags = changes.newTags[id] ?? [];
  const changed = mark !== undefined || renamed || newTags.length > 0;
  return (
    <li className={changed ? "scenario-box scenario-box-changed" : "scenario-box"}>
      {mark && <span className="scenario-box-mark">{mark}</span>}
      <BoxBody box={box} renamed={renamed} newTags={newTags} />
    </li>
  );
}

/** A box a step removed, dashed, under the word of a removal. */
export function RemovedBox({ box, word }: { box: ScenarioBox; word: string | undefined }) {
  return (
    <p className="scenario-box scenario-box-removed">
      <span className="scenario-box-mark">{word}</span>
      <BoxBody box={box} renamed={false} newTags={[]} />
    </p>
  );
}

function BoxBody({ box, renamed, newTags }: { box: ScenarioBox; renamed: boolean; newTags: string[] }) {
  return (
    <>
      <span className={renamed ? "scenario-box-name scenario-new" : "scenario-box-name"}>
        {renamed && <Decor className="scenario-new-mark">→</Decor>}
        <InlineText text={box.name} />
      </span>
      {box.tags?.map((tag) => (
        <span className={newTags.includes(tag) ? "scenario-tag scenario-new" : "scenario-tag"} key={tag}>
          {newTags.includes(tag) && <Decor className="scenario-new-mark">→</Decor>}
          <InlineText text={tag} />
        </span>
      ))}
    </>
  );
}

/** The values of a state, each its name and its text, with an arrow before a text the step changed. */
export function ValueList({ values, changed }: { values: StateValues; changed: string[] }) {
  return (
    <dl className="scenario-values">
      {Object.entries(values).map(([name, value]) => (
        <div className={changed.includes(name) ? "scenario-value scenario-new" : "scenario-value"} key={name}>
          <dt>{name}</dt>
          <dd>
            {changed.includes(name) && <Decor className="scenario-new-mark">→</Decor>}
            <InlineText text={value} />
          </dd>
        </div>
      ))}
    </dl>
  );
}

/** The boxes a step removed from one end of a row or a list, drawn beyond that end. */
export function RemovedBoxes({ changes, at, word }: { changes: BoxChanges; at: "start" | "end"; word?: string }) {
  const removed = changes.removed.filter((found) => found.at === at);
  if (removed.length === 0) return null;
  return (
    <div className={`scenario-removed scenario-removed-${at}`}>
      {removed.map(({ box }) => (
        <RemovedBox box={box} word={word} key={boxId(box)} />
      ))}
    </div>
  );
}
