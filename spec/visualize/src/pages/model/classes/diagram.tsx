import { use } from "react";
import { useMap } from "../../../map/use-map";
import { fit, meets, type Size, type View, visible } from "../../../map/view";
import { href, useRoute } from "../../../route/route";
import { classModel } from "./graph";
import { Legend, Markers } from "./notation";
import { SheetView } from "./sheet-view";
import { limitsIn, isOpen, sheetAt, sheetsOf } from "./sheets";
import "./diagram.css";

const BUTTON_STEP = 1.6;

// Made once, since a promise made while rendering would be a new one at each render
const placing = sheetsOf(classModel).then((sheets) => {
  const { world } = sheets[0];
  const targets = new Map(sheets.map((sheet) => [sheet.id, (port: Size) => fit(sheet.world, port)]));
  const whole = (port: Size) => fit(world, port);
  return {
    sheets,
    world,
    targetOf: (id: string | undefined) => targets.get(id) ?? whole,
    limitsOf: (view: View, port: Size) => limitsIn(sheets, view, port),
  };
});

/** The elements of the model as UML class diagrams, one for each level, with the inside of an element in its box. `item` is the item of the model to mark. */
export function ClassDiagram({ item }: { item?: string }) {
  const { sheets, world, targetOf, limitsOf } = use(placing);
  const opened = useRoute().params.get("in") ?? undefined;
  const { ref, port, view, zoom, flyBack, handlers } = useMap({ world, targetOf: targetOf(opened), limitsOf });
  const seen = port && view && visible(view, port);
  const path = port && view ? sheetAt(sheets, view, port).path : [];

  const placeLink = (id: string | undefined, name: string) => (
    <a
      href={href("model", { in: id })}
      aria-current={id === path.at(-1) ? "true" : undefined}
      // The address does not change when the reader moved away from its place by hand
      onClick={id === opened ? flyBack : undefined}
    >
      {name}
    </a>
  );
  return (
    <section className="classes">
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
                />
              ))}
        </svg>
      </div>
    </section>
  );
}
