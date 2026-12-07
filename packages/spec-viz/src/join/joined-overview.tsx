import { isLikeC4ViewId, ReactLikeC4 } from "likec4:react";
import { useCallback, useEffect, useRef, useState } from "react";
import texts from "virtual:ui-texts";
import { nodeRenderers } from "../diagram/nodes.tsx";
import { Decor, DecorDrawing } from "../ui/decor.tsx";
import { type Mark, overviewMarks } from "./overview-marks.ts";

/**
 * The overview (the LikeC4 view `viewId`) drawn small for the eye, with a mark over the box of each element of `lit`.
 * What the marks show is also said in words beside it, so that screen readers skip the drawing.
 */
export function JoinedOverview({ viewId, lit }: { viewId: string; lit: string[] }) {
  const frame = useRef<HTMLDivElement>(null);
  const [marks, setMarks] = useState<Mark[]>([]);
  const key = lit.join(" ");
  const measure = useCallback(() => {
    const element = frame.current;
    const root = element?.querySelector(".likec4-view")?.shadowRoot;
    if (!element || !root) return;
    const boxOf = (fqn: string) =>
      root.querySelector(`.react-flow__node[data-id="${CSS.escape(fqn)}"]`)?.getBoundingClientRect();
    setMarks(overviewMarks(element.getBoundingClientRect(), key ? key.split(" ") : [], boxOf));
  }, [key]);

  // LikeC4 fits the drawing to the frame after it draws, and again when the frame changes its size.
  const watch = useRef<MutationObserver | null>(null);
  const watchViewport = useCallback(() => {
    const viewport = frame.current?.querySelector(".likec4-view")?.shadowRoot?.querySelector(".react-flow__viewport");
    if (!viewport) return;
    watch.current?.disconnect();
    watch.current = new MutationObserver(measure);
    watch.current.observe(viewport, { attributes: true, attributeFilter: ["style"] });
    requestAnimationFrame(measure);
  }, [measure]);
  useEffect(() => {
    measure();
    watchViewport();
    const element = frame.current;
    if (!element) return undefined;
    const resized = new ResizeObserver(() => requestAnimationFrame(measure));
    resized.observe(element);
    return () => {
      resized.disconnect();
      watch.current?.disconnect();
    };
  }, [measure, watchViewport]);

  if (!isLikeC4ViewId(viewId)) return null;
  return (
    <div className="join-overview">
      <p className="join-overview-caption">{texts.joins.overview}</p>
      <div className="join-overview-frame" ref={frame}>
        <DecorDrawing className="join-overview-drawing">
          <ReactLikeC4
            viewId={viewId}
            renderNodes={nodeRenderers}
            showNavigationButtons={false}
            controls={false}
            enableSearch={false}
            enableElementDetails={false}
            enableRelationshipDetails={false}
            pannable={false}
            zoomable={false}
            background="transparent"
            fitViewPadding={12}
            onInitialized={watchViewport}
          />
        </DecorDrawing>
        {marks.map((mark) => (
          <Decor
            key={mark.fqn}
            className="join-mark"
            style={{ left: mark.left, top: mark.top, width: mark.width, height: mark.height }}
          />
        ))}
      </div>
    </div>
  );
}
