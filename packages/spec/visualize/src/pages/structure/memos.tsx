import { Panel, ViewportPortal, useReactFlow, useViewport } from "@xyflow/react";
import { useState, type PointerEvent } from "react";
import { createStore } from "./storage";

type Memo = { id: string; x: number; y: number; text: string };

const store = createStore<Memo[]>("spec-visualize-structure-memos");

/** Notes of the reader, placed in the coordinates of the diagram. */
export function Memos({ diagramId }: { diagramId: string }) {
  const [memos, setMemos] = useState(() => store.read(diagramId) ?? []);
  const { screenToFlowPosition } = useReactFlow();
  const { zoom } = useViewport();

  const save = (next: Memo[]): void => {
    store.write(diagramId, next);
    setMemos(next);
  };
  const patched = (id: string, change: Partial<Memo>): Memo[] =>
    memos.map((memo) => (memo.id === id ? { ...memo, ...change } : memo));
  const add = (event: { currentTarget: Element }): void => {
    const button = event.currentTarget.getBoundingClientRect();
    const at = screenToFlowPosition({ x: button.left - 80, y: button.bottom + 16 });
    save([...memos, { id: crypto.randomUUID(), ...at, text: "" }]);
  };
  const drag = (memo: Memo) => (start: PointerEvent) => {
    start.preventDefault();
    const at = (event: globalThis.PointerEvent): Partial<Memo> => ({
      x: memo.x + (event.clientX - start.clientX) / zoom,
      y: memo.y + (event.clientY - start.clientY) / zoom,
    });
    const move = (event: globalThis.PointerEvent): void => setMemos(patched(memo.id, at(event)));
    const end = (event: globalThis.PointerEvent): void => {
      save(patched(memo.id, at(event)));
      window.removeEventListener("pointermove", move);
      window.removeEventListener("pointerup", end);
    };
    window.addEventListener("pointermove", move);
    window.addEventListener("pointerup", end);
  };

  return (
    <>
      <Panel position="top-right">
        <button type="button" className="structure-button" onClick={add}>
          メモを足す
        </button>
      </Panel>
      <ViewportPortal>
        {memos.map((memo) => (
          <div
            key={memo.id}
            className="structure-memo nodrag nopan nowheel"
            style={{ transform: `translate(${memo.x}px, ${memo.y}px)` }}
          >
            <div className="structure-memo-handle" onPointerDown={drag(memo)}>
              <span>メモ</span>
              <button
                type="button"
                aria-label="メモを消す"
                onPointerDown={(event) => event.stopPropagation()}
                onClick={() => save(memos.filter((other) => other.id !== memo.id))}
              >
                ×
              </button>
            </div>
            <textarea
              aria-label="メモの文"
              value={memo.text}
              onChange={(event) => save(patched(memo.id, { text: event.target.value }))}
            />
          </div>
        ))}
      </ViewportPortal>
    </>
  );
}
