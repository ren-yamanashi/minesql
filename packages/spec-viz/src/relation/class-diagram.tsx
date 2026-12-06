import { useEffect, useRef } from "react";
import type { RelationClassDiagram } from "../../site/relations.ts";
import { useMermaid } from "../flow/use-mermaid.ts";

// mermaid shrinks a diagram wider than the page to the page's width, where the text of a wide one is too small to read:
// drawn at its own size, it scrolls sideways instead.
function drawAtOwnSize(svg: SVGSVGElement) {
  svg.style.cssText += `width: ${svg.viewBox.baseVal.width}px; max-width: none;`;
}

/** A classDiagram of the specification, drawn by mermaid as it is; its source when mermaid cannot draw it. */
export function ClassDiagram({ diagram }: { diagram: RelationClassDiagram }) {
  const canvas = useRef<HTMLDivElement>(null);
  const { failed } = useMermaid(diagram.source, canvas, drawAtOwnSize);
  useEffect(() => {
    if (failed !== undefined) console.error(failed);
  }, [failed]);

  return (
    <div className="flow class-diagram">
      {diagram.title && <h4 className="flow-title">{diagram.title}</h4>}
      {failed !== undefined ? (
        <pre className="class-diagram-source">{diagram.source}</pre>
      ) : (
        <div className="flow-canvas" ref={canvas} />
      )}
    </div>
  );
}
