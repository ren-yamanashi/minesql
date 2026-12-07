import { useEffect, useRef } from "react";
import texts from "virtual:ui-texts";
import type { PageClass } from "../../site/models.ts";
import type { RelationClassDiagram } from "../../site/relations.ts";
import { fill } from "../../site/ui-texts.ts";
import { useMermaid } from "../flow/use-mermaid.ts";
import { showHintsOnDrawn } from "../ui/drawn-hints.ts";
import { Figure } from "../ui/figure.tsx";
import { roundClassBoxes } from "./class-boxes.ts";
import { toneClasses } from "./class-tones.ts";
import { Heading } from "../ui/section.tsx";

const smallest = 0.75;

// mermaid wraps the label of a line at a fixed 200px, inside a Japanese word, and no setting changes that width: the
// class diagrams of the site's models keep each label on one line through the CSS mermaid puts in the SVG it measures
// the label in, and draw a class without attributes or operations as its name alone, without two empty compartments
// (the specification's diagrams are drawn as they were).
const modelLook =
  '%%{init: {"class": {"hideEmptyMembersBox": true}, "themeCSS": ".labelBkg { max-width: none !important; }"}}%%';

// mermaid shrinks a diagram wider than the page to the page's width, where the text of a wide one is too small to read:
// it shrinks to no less than this share of its own size, and scrolls sideways beyond it.
function drawAtReadableSize(svg: SVGSVGElement) {
  const width = svg.viewBox.baseVal.width;
  svg.style.cssText += `width: 100%; max-width: ${width}px; min-width: ${width * smallest}px;`;
}

function drawClasses(svg: SVGSVGElement) {
  drawAtReadableSize(svg);
  roundClassBoxes(svg);
}

const isClassDiagram = (source: string) => /^\s*classDiagram\b/.test(source);

// The specification's text also draws flowcharts as they are, with this component.
function figureName({ title, source }: RelationClassDiagram): string {
  const classes = isClassDiagram(source);
  if (!title) return classes ? texts.figure.classDiagrams : texts.playback.flowchart;
  return fill(classes ? texts.figure.classDiagram : texts.figure.flowchart, { title });
}

interface ClassDiagramProps {
  diagram: RelationClassDiagram;
  /** What the drawing is called, when its title is drawn outside it. */
  name?: string;
  /** How the classes are filled and described (a class diagram of the site's models). */
  classes?: PageClass[];
}

/** A classDiagram of the specification, drawn by mermaid as it is; its source when mermaid cannot draw it. */
export function ClassDiagram({ diagram, name, classes }: ClassDiagramProps) {
  const canvas = useRef<HTMLDivElement>(null);
  const source = classes ? `${modelLook}\n${diagram.source}` : diagram.source;
  const uml = isClassDiagram(diagram.source);
  const { drawn, failed } = useMermaid(source, canvas, uml ? drawClasses : drawAtReadableSize);
  useEffect(() => {
    if (failed !== undefined) console.error(failed);
  }, [failed]);
  useEffect(() => {
    const svg = canvas.current?.querySelector("svg");
    if (!svg || !classes || drawn === 0) return undefined;
    return showHintsOnDrawn(toneClasses(svg, diagram.id, classes, texts.classes));
  }, [drawn, classes, diagram.id]);

  return (
    <div className={uml ? "flow class-diagram class-diagram-uml" : "flow class-diagram"}>
      {diagram.title && <Heading className="flow-title">{diagram.title}</Heading>}
      {failed !== undefined ? (
        <pre className="class-diagram-source">{diagram.source}</pre>
      ) : (
        <Figure name={name ?? figureName(diagram)}>
          <div className="flow-canvas" ref={canvas} />
        </Figure>
      )}
    </div>
  );
}
