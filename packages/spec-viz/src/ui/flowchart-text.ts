import { fill, type UiTexts } from "../../site/ui-texts.ts";
import { plainText } from "../flow/walk.ts";
import type { TextGroup } from "./diagram-text.ts";

interface Vertex {
  id: string;
  label: string;
}

interface Arrow {
  id: string;
  from: string;
  to: string;
  label?: string | undefined;
}

/** A flowchart as text: its steps in the order it writes them, then its arrows, each from a step to a step. */
export function flowchartText(vertices: Vertex[], arrows: Arrow[], words: UiTexts["flowchart"]): TextGroup[] {
  const labelOf = (id: string) => plainText(vertices.find((vertex) => vertex.id === id)?.label ?? id);
  return [
    {
      heading: words.steps,
      items: vertices.map((vertex) => ({ key: vertex.id, text: plainText(vertex.label), children: [] })),
    },
    {
      heading: words.arrows,
      items: arrows.map((arrow) => {
        const ends = { from: labelOf(arrow.from), to: labelOf(arrow.to) };
        const text = arrow.label
          ? fill(words.labelled, { ...ends, label: plainText(arrow.label) })
          : fill(words.arrow, ends);
        return { key: arrow.id, text, children: [] };
      }),
    },
  ];
}
