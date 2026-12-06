import { useEffect, useRef } from "react";
import type { RelationClassDiagram } from "../../site/relations.ts";
import { useMermaid } from "../flow/use-mermaid.ts";

const smallest = 0.75;

// mermaid shrinks a diagram wider than the page to the page's width, where the text of a wide one is too small to read:
// it shrinks to no less than this share of its own size, and scrolls sideways beyond it.
function drawAtReadableSize(svg: SVGSVGElement) {
  const width = svg.viewBox.baseVal.width;
  svg.style.cssText += `width: 100%; max-width: ${width}px; min-width: ${width * smallest}px;`;
}

/** A classDiagram of the specification, drawn by mermaid as it is; its source when mermaid cannot draw it. */
export function ClassDiagram({ diagram }: { diagram: RelationClassDiagram }) {
  const canvas = useRef<HTMLDivElement>(null);
  const { failed } = useMermaid(diagram.source, canvas, drawAtReadableSize);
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
