import { useEffect, useRef, useState } from "react";
import type { RelationClassDiagram } from "../../site/relations.ts";
import { renderFlowchart } from "../flow/mermaid-svg.ts";
import { pageChanged } from "../transition/zoom.ts";

/** A classDiagram of the specification, drawn by mermaid as it is; its source when mermaid cannot draw it. */
export function ClassDiagram({ diagram }: { diagram: RelationClassDiagram }) {
  const canvas = useRef<HTMLDivElement>(null);
  const [failed, setFailed] = useState(false);

  useEffect(() => {
    let live = true;
    // Like the flowcharts, drawn after the zoom from the overview: drawing during it drops the zoom's frames.
    pageChanged()
      .then(() => (live ? renderFlowchart(diagram.source) : undefined))
      .then(
        (svg) => {
          if (!live || svg === undefined || !canvas.current) return;
          canvas.current.innerHTML = svg;
          // mermaid shrinks a diagram wider than the page to the page's width, where the text of a wide one is too
          // small to read: drawn at its own size, it scrolls sideways instead.
          const drawn = canvas.current.querySelector("svg");
          if (drawn) drawn.style.cssText += `width: ${drawn.viewBox.baseVal.width}px; max-width: none;`;
        },
        (error: unknown) => {
          console.error(error);
          if (live) setFailed(true);
        },
      );
    return () => {
      live = false;
    };
  }, [diagram.source]);

  return (
    <div className="flow class-diagram">
      {diagram.title && <h4 className="flow-title">{diagram.title}</h4>}
      {failed ? (
        <pre className="class-diagram-source">{diagram.source}</pre>
      ) : (
        <div className="flow-canvas" ref={canvas} />
      )}
    </div>
  );
}
