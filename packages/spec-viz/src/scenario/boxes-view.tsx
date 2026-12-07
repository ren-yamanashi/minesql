import texts from "virtual:ui-texts";
import { boxId } from "../../extract/scenario-box.ts";
import type { BoxesState, BoxesWords, BoxRow } from "../../extract/scenario-boxes.ts";
import { type BoxChanges, changedValues, noChanges, rowChanges } from "../../site/box-changes.ts";
import { NamedList } from "../ui/list.tsx";
import { BoxItem, RemovedBoxes, ValueList } from "./box-parts.tsx";

interface BoxesViewProps {
  words: BoxesWords;
  /** The state before the step; undefined before the first step, which changes nothing. */
  before: BoxesState | undefined;
  after: BoxesState;
}

/** Rows of boxes after a step, under the values of the state, each box marked with what the step did to it. */
export function BoxesView({ words, before, after }: BoxesViewProps) {
  const changes = before ? rowChanges(before, after) : after.rows.map(() => noChanges);
  return (
    <div className="scenario-boxes">
      {after.values && <ValueList values={after.values} changed={changedValues(before?.values, after.values)} />}
      {after.rows.map((row, index) => (
        <Row row={row} changes={changes[index] ?? noChanges} words={words} key={row.name ?? index} />
      ))}
    </div>
  );
}

function Row({ row, changes, words }: { row: BoxRow; changes: BoxChanges; words: BoxesWords }) {
  return (
    <div className="scenario-row">
      {row.name && <p className="scenario-row-name">{row.name}</p>}
      <div className="scenario-line">
        <RemovedBoxes changes={changes} at="start" word={words.removed} />
        {row.boxes.length === 0 ? (
          <p className="scenario-box scenario-box-empty">{words.empty}</p>
        ) : (
          <NamedList className="scenario-line-boxes" name={row.name ?? texts.scenarios.boxRow}>
            {row.boxes.map((box) => (
              <BoxItem box={box} changes={changes} words={words} key={boxId(box)} />
            ))}
          </NamedList>
        )}
        <RemovedBoxes changes={changes} at="end" word={words.removed} />
      </div>
    </div>
  );
}
