import { use, useCallback, useEffect, useLayoutEffect, useRef, useState } from "react";
import { useMap } from "../../../map/use-map";
import { fit, meets, type Size, type View, visible } from "../../../map/view";
import { moduleId } from "../../../model/model";
import { href, useRoute } from "../../../route/route";
import type { Arrangement } from "./arrange";
import kept from "./arrangement.json";
import { classModel } from "./graph";
import { Legend, Markers } from "./notation";
import { SheetView } from "./sheet-view";
import { draw, isOpen, keyOf, limitsIn, sheetAt } from "./sheets";
import { canArrange, type State, useArrange } from "./use-arrange";
import "./diagram.css";
import "./arranging.css";

const BUTTON_STEP = 1.6;

// After a change of the code, the file as it was when the page was opened would undo what the reader arranged since
const arrangement: Arrangement =
  import.meta.hot?.data.arrangement ?? (kept as Record<string, Arrangement | undefined>)[moduleId] ?? {};
// Made once, since a promise made while rendering would be a new one at each render
const arranged = draw(classModel, arrangement).then((drawing) => {
  const last: { current: State } = { current: { drawing, arrangement } };
  import.meta.hot?.dispose((data) => {
    data.arrangement = last.current.arrangement;
  });
  return last;
});

/** The elements of the model as UML class diagrams, one for each level, with the inside of an element in its box. `item` is the item of the model to mark. */
export function ClassDiagram({ item }: { item?: string }) {
  const arranging = useArrange(use(arranged));
  const { sheets, undo } = arranging;
  const [isArranging, setIsArranging] = useState(false);
  const opened = useRoute().params.get("in") ?? undefined;

  const latest = useRef(sheets);
  useLayoutEffect(() => {
    latest.current = sheets;
  }, [sheets]);
  // The same function while the reader arranges the diagrams, or the map would fly at each step
  const targetOf = useCallback(
    (port: Size) => fit((latest.current.find(({ id }) => id === opened) ?? latest.current[0]).world, port),
    [opened],
  );
  const limitsOf = useCallback((view: View, port: Size) => limitsIn(latest.current, view, port), []);
  const { ref, port, view, zoom, flyBack, handlers } = useMap({ world: sheets[0].world, targetOf, limitsOf });
  const seen = port && view && visible(view, port);
  const path = port && view ? sheetAt(sheets, view, port).path : [];
  const here = path.at(-1);

  useEffect(() => {
    if (!isArranging) return;
    const onKey = (event: KeyboardEvent) => {
      if (event.key !== "z" || !(event.metaKey || event.ctrlKey) || event.target instanceof HTMLInputElement) return;
      event.preventDefault();
      undo();
    };
    window.addEventListener("keydown", onKey);
    return () => window.removeEventListener("keydown", onKey);
  }, [isArranging, undo]);

  const placeLink = (id: string | undefined, name: string) => (
    <a
      href={href("model", { in: id })}
      aria-current={id === here ? "true" : undefined}
      // The address does not change when the reader moved away from its place by hand
      onClick={id === opened ? flyBack : undefined}
    >
      {name}
    </a>
  );
  return (
    <section className={`classes ${isArranging ? "is-arranging" : ""}`}>
      <header>
        <h2>構成要素のクラス図</h2>
        <Legend />
        <div className="classes-place">
          <nav className="classes-path" aria-label="今いる場所">
            <ol>
              <li>{placeLink(undefined, "全体")}</li>
              {path.map((id) => (
                <li key={id}>{placeLink(id, classModel.elements[id].name)}</li>
              ))}
            </ol>
          </nav>
          {canArrange && (
            <div className="classes-arranging">
              {isArranging && (
                <>
                  <span role="status">{arranging.isSaved ? "保存済み" : "保存中"}</span>
                  <button type="button" disabled={!arranging.canUndo} onClick={undo}>
                    元に戻す
                  </button>
                  <button
                    type="button"
                    disabled={arranging.arrangement[keyOf(here)] === undefined}
                    onClick={() => void arranging.reset(here)}
                  >
                    「{here === undefined ? "全体" : classModel.elements[here].name}」を自動の配置に戻す
                  </button>
                </>
              )}
              <button type="button" aria-pressed={isArranging} onClick={() => setIsArranging(!isArranging)}>
                配置を直す
              </button>
            </div>
          )}
          <div className="classes-buttons">
            <button type="button" aria-label="拡大" onClick={() => zoom(BUTTON_STEP)}>
              ＋
            </button>
            <button type="button" aria-label="縮小" onClick={() => zoom(1 / BUTTON_STEP)}>
              −
            </button>
          </div>
        </div>
      </header>
      <div ref={ref} className="classes-window" {...handlers}>
        <svg
          viewBox={seen && `${seen.x} ${seen.y} ${seen.width} ${seen.height}`}
          role="img"
          aria-label="構成要素のクラス図"
        >
          <Markers />
          {seen &&
            sheets
              .filter((sheet) => isOpen(sheet, view, port) && meets(sheet.world, seen))
              .map((sheet) => (
                <SheetView
                  key={sheet.id ?? ""}
                  sheet={sheet}
                  place={opened}
                  item={item}
                  isAround={sheet.path.length < path.length && sheet.path.every((id, at) => id === path[at])}
                  isWithin={sheet.path.length > path.length}
                  // The others lie under or in this one, and would take the drags that are meant for the picture
                  onGrab={isArranging && sheet.id === here ? arranging.grab : undefined}
                />
              ))}
        </svg>
      </div>
    </section>
  );
}
