import { type PointerEvent, useCallback, useEffect, useRef, useState } from "react";
import { type Arrangement, bounded, type Grab, moved, savedOf } from "./arrange";
import type { Placed } from "./layout";
import { type Drawing, drawingIn, keyOf, layOut, placeAlone, withPlaced } from "./sheets";

export type State = { drawing: Drawing; arrangement: Arrangement };

/** How far the pointer moves, in pixels, before a press is a drag and no longer a click. */
const SLACK = 4;

/** Only the dev server can keep the arrangement in the source. */
export const canArrange = import.meta.hot !== undefined;

const grabOf = (target: Element): Grab | undefined => {
  const found = target.closest<SVGElement>("[data-grab]")?.dataset.grab;
  return found === undefined ? undefined : (JSON.parse(found) as Grab);
};

/** The diagrams as the reader arranges them, with every change kept in the source by the dev server. `kept` holds the last change for when the reader comes back from another page. */
export function useArrange(kept: { current: State }) {
  const [state, setState] = useState(kept.current);
  const [sheets, setSheets] = useState(() => layOut(kept.current.drawing));
  const [past, setPast] = useState<State[]>([]);
  const [isSaved, setIsSaved] = useState(true);
  const latest = useRef(state);

  const show = useCallback((next: State) => {
    latest.current = next;
    setState(next);
    setSheets(layOut(next.drawing));
  }, []);

  const save = useCallback(
    (next: State) => {
      show(next);
      kept.current = next;
      setIsSaved(false);
      import.meta.hot?.send("classes:arrange", next.arrangement);
    },
    [kept, show],
  );

  useEffect(() => {
    const onSaved = () => setIsSaved(true);
    import.meta.hot?.on("classes:arranged", onSaved);
    return () => import.meta.hot?.off("classes:arranged", onSaved);
  }, []);

  const undo = useCallback(() => {
    const before = past.at(-1);
    if (before === undefined) return;
    setPast(past.slice(0, -1));
    save(before);
  }, [past, save]);

  /** Starts to drag what is under the pointer in the diagram of the element. */
  const grab = useCallback(
    (id: string | undefined, event: PointerEvent<SVGGElement>) => {
      const held = event.button === 0 ? grabOf(event.target as Element) : undefined;
      const scale = event.currentTarget.getScreenCTM()?.a;
      if (held === undefined || scale === undefined) return;
      // The picture would move along
      event.stopPropagation();
      const before = latest.current;
      const from = { x: event.clientX, y: event.clientY };
      const { placed } = drawingIn(before.drawing, id);
      let result: Placed | undefined;
      const onMove = ({ clientX, clientY }: globalThis.PointerEvent) => {
        const by = { x: clientX - from.x, y: clientY - from.y };
        if (result === undefined && Math.hypot(by.x, by.y) < SLACK) return;
        result = moved(placed, held, { x: by.x / scale, y: by.y / scale });
        show({ ...before, drawing: withPlaced(before.drawing, id, result) });
      };
      const onEnd = () => {
        window.removeEventListener("pointermove", onMove);
        window.removeEventListener("pointerup", onEnd);
        window.removeEventListener("pointercancel", onEnd);
        if (result === undefined) return;
        // The click that ends a drag must not follow the link of the box
        const onClick = (click: MouseEvent) => {
          click.preventDefault();
          click.stopPropagation();
        };
        window.addEventListener("click", onClick, { capture: true });
        setTimeout(() => window.removeEventListener("click", onClick, { capture: true }));
        const next = bounded(result);
        setPast((all) => [...all, before]);
        save({
          drawing: withPlaced(before.drawing, id, next),
          arrangement: { ...before.arrangement, [keyOf(id)]: savedOf(next) },
        });
      };
      window.addEventListener("pointermove", onMove);
      window.addEventListener("pointerup", onEnd);
      window.addEventListener("pointercancel", onEnd);
    },
    [save, show],
  );

  /** Lays the diagram of the element out as if nobody had arranged it. */
  const reset = async (id: string | undefined) => {
    const before = latest.current;
    const placed = await placeAlone(drawingIn(before.drawing, id));
    setPast((all) => [...all, before]);
    const { [keyOf(id)]: _dropped, ...arrangement } = before.arrangement;
    save({ drawing: withPlaced(before.drawing, id, placed), arrangement });
  };

  return { sheets, grab, undo, canUndo: past.length > 0, reset, isSaved, arrangement: state.arrangement };
}
