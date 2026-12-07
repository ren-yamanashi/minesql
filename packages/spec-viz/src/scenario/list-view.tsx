import { type CSSProperties, Fragment, type ReactNode } from "react";
import texts from "virtual:ui-texts";
import { boxId } from "../../extract/scenario-box.ts";
import { isRun, type ListState, type ListWords } from "../../extract/scenario-list.ts";
import { changedValues, listChanges, noChanges } from "../../site/box-changes.ts";
import { fill } from "../../site/ui-texts.ts";
import { Decor } from "../ui/decor.tsx";
import { NamedList } from "../ui/list.tsx";
import { BoxItem, RemovedBoxes, ValueList } from "./box-parts.tsx";
import { type ListPart, listParts } from "./list-layout.ts";
import { countText } from "./scenario-text.ts";

const words = texts.scenarios;

interface ListViewProps {
  list: ListWords;
  /** The state before the step; undefined before the first step, which changes nothing. */
  before: ListState | undefined;
  after: ListState;
}

/**
 * A list after a step, from its head to its tail (where it wraps, they run on), under the values of the state, with the
 * boxes the step removed beyond the end they were nearer to. Its divider
 * splits it into two parts, each under its name and its length. Counted items take room by their count, so that the
 * lengths of the parts show in their widths.
 */
export function ListView({ list, before, after }: ListViewProps) {
  const changes = before ? listChanges(before, after) : noChanges;
  const old = before ? listParts(before, list) : undefined;
  const name = fill(words.list, { head: list.head, tail: list.tail });
  return (
    <div className="scenario-list">
      {after.values && <ValueList values={after.values} changed={changedValues(before?.values, after.values)} />}
      <div className="scenario-line">
        <RemovedBoxes changes={changes} at="start" word={list.removed} />
        <Decor className="scenario-end">{list.head}</Decor>
        {after.items.length === 0 && <p className="scenario-box scenario-box-empty">{list.empty}</p>}
        {after.items.length > 0 &&
          listParts(after, list).map((part, index) => (
            <Fragment key={index}>
              {index > 0 && <p className="scenario-divider">{list.divider}</p>}
              <Part part={part} list={list} lengthChanged={old !== undefined && old[index]?.length !== part.length}>
                <NamedList className="scenario-line-boxes" name={part.name ?? name}>
                  {part.items.map((item, place) =>
                    isRun(item) ? (
                      <li className="scenario-run" style={{ flexGrow: item.count }} key={`run ${place}`}>
                        {countText(item.count, list.unit ?? "", words)}
                      </li>
                    ) : (
                      <BoxItem box={item} changes={changes} words={list} key={boxId(item)} />
                    ),
                  )}
                </NamedList>
              </Part>
            </Fragment>
          ))}
        <Decor className="scenario-end">{list.tail}</Decor>
        <RemovedBoxes changes={changes} at="end" word={list.removed} />
      </div>
    </div>
  );
}

interface PartProps {
  part: ListPart;
  list: ListWords;
  lengthChanged: boolean;
  children: ReactNode;
}

/** A part of the list under its name and, for a list whose items are counted, its length, which sets its width. */
function Part({ part, list, lengthChanged, children }: PartProps) {
  const counted = list.unit !== undefined;
  const style: CSSProperties | undefined = counted ? { flexGrow: part.length } : undefined;
  return (
    <div className={counted ? "scenario-part scenario-part-counted" : "scenario-part"} style={style}>
      {(part.name !== undefined || counted) && (
        <p className="scenario-part-name">
          {part.name}
          {counted && (
            <span className={lengthChanged ? "scenario-length scenario-new" : "scenario-length"}>
              {lengthChanged && <Decor className="scenario-new-mark">→</Decor>}
              {countText(part.length, list.unit ?? "", words)}
            </span>
          )}
        </p>
      )}
      {children}
    </div>
  );
}
