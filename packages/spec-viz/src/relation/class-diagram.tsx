import { useEffect, useRef } from "react";
import texts from "virtual:ui-texts";
import type { RelationClassDiagram } from "../../site/relations.ts";
import { fill } from "../../site/ui-texts.ts";
import { useMermaid } from "../flow/use-mermaid.ts";
import { Figure } from "../ui/figure.tsx";
import { Heading } from "../ui/section.tsx";

const smallest = 0.75;

// mermaid shrinks a diagram wider than the page to the page's width, where the text of a wide one is too small to read:
// it shrinks to no less than this share of its own size, and scrolls sideways beyond it.
function drawAtReadableSize(svg: SVGSVGElement) {
  const width = svg.viewBox.baseVal.width;
  svg.style.cssText += `width: 100%; max-width: ${width}px; min-width: ${width * smallest}px;`;
}

// The specification's text also draws flowcharts as they are, with this component.
function figureName({ title, source }: RelationClassDiagram): string {
  const classes = /^\s*classDiagram\b/.test(source);
  if (!title) return classes ? texts.figure.classDiagrams : texts.playback.flowchart;
  return fill(classes ? texts.figure.classDiagram : texts.figure.flowchart, { title });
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
      {diagram.title && <Heading className="flow-title">{diagram.title}</Heading>}
      {failed !== undefined ? (
        <pre className="class-diagram-source">{diagram.source}</pre>
      ) : (
        <Figure name={figureName(diagram)}>
          <div className="flow-canvas" ref={canvas} />
        </Figure>
      )}
    </div>
  );
}
