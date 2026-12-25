import type { LayoutedView } from "@likec4/core/types";
import { LikeC4Diagram, LikeC4EditorProvider, LikeC4ModelProvider, createLikeC4Editor } from "@likec4/diagram";
import { LikeC4MantineProvider } from "@likec4/diagram/custom";
import "@likec4/diagram/styles.css";
import { use, useMemo, useState } from "react";
import { BoxContext, boxRenderers } from "./box";
import type { Detail } from "./box-size";
import type { Diagram } from "./diagram";
import { layOut, toLikeC4Model, type Direction, type LaidOut } from "./likec4";
import { Memos } from "./memos";
import { createStore } from "./storage";
import "./canvas.css";

/** A layout holds its own boxes and lines, so it is kept with what it drew, to tell when the model has changed since. */
type SavedLayout = { drawn: string; layout: LayoutedView };

const layouts = createStore<SavedLayout>("spec-visualize-structure-layouts");
const cache = new Map<string, Promise<LaidOut>>();

function layOutOnce(id: string, diagram: Diagram, detail: Detail, direction: Direction): Promise<LaidOut> {
  const known = cache.get(id);
  if (known !== undefined) return known;
  const started = layOut(id, diagram, detail, direction);
  cache.set(id, started);
  return started;
}

type Props = {
  /** Names the diagram and everything that changes its layout, since a saved layout fits only that. */
  id: string;
  diagram: Diagram;
  detail: Detail;
  direction: Direction;
  selected: string | undefined;
  onSelect: (elementId: string | undefined) => void;
};

export function Canvas({ id, diagram, detail, direction, selected, onSelect }: Props) {
  const laidOut = use(layOutOnce(id, diagram, detail, direction));
  const drawn = useMemo(() => JSON.stringify([diagram.boxes, diagram.lines]), [diagram]);
  const [stored, setStored] = useState(() => layouts.read(id));
  const outdated = stored !== undefined && stored.drawn !== drawn;
  const saved = outdated ? undefined : stored?.layout;
  const model = useMemo(() => toLikeC4Model(laidOut, saved), [laidOut, saved]);
  const save = (layout: LayoutedView | undefined): void => {
    const next = layout && { drawn, layout };
    layouts.write(id, next);
    setStored(next);
  };
  const editor = useMemo(
    () =>
      createLikeC4Editor({
        fetchView: (_id, layout) => (layout === "auto" || saved === undefined ? laidOut.view : saved),
        handleChange: (_id, change) => {
          if (change.op === "save-view-snapshot") save(change.layout);
          if (change.op === "reset-manual-layout") save(undefined);
          return { waitForViewSync: false };
        },
      }),
    [laidOut, saved],
  );
  const context = useMemo(() => ({ boxes: diagram.boxes, detail, selected }), [diagram, detail, selected]);
  const view = model.view(id as never).$layouted as LayoutedView;
  return (
    <BoxContext value={context}>
      {/* The page has only light colors, and LikeC4 would follow the setting of the system */}
      <LikeC4MantineProvider forceColorScheme="light">
        <LikeC4ModelProvider likec4model={model}>
          <LikeC4EditorProvider editor={editor}>
            <LikeC4Diagram
              view={view}
              // LikeC4 starts read-only, and the button that turns it off is among the controls hidden below
              onInitialized={({ diagram: api }) => api.toggleFeature("ReadOnly", false)}
              renderNodes={boxRenderers}
              onNodeClick={(node) => onSelect(diagram.boxes.find((box) => box.id === node.id)?.elementId)}
              onCanvasClick={() => onSelect(undefined)}
              controls={false}
              enableSearch={false}
              fitView
              fitViewPadding={24}
              maxZoom={1.6}
            >
              <Memos diagramId={id} />
            </LikeC4Diagram>
          </LikeC4EditorProvider>
        </LikeC4ModelProvider>
      </LikeC4MantineProvider>
      {outdated && (
        <p className="structure-outdated">保存した配置の後にモデルが変わったので、自動の配置で表示している</p>
      )}
      {saved !== undefined && (
        <button type="button" className="structure-reset" onClick={() => save(undefined)}>
          自動の配置に戻す
        </button>
      )}
    </BoxContext>
  );
}
