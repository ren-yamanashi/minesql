import { type LikeC4ViewId, useLikeC4View } from "likec4:react";
import { RichText } from "likec4/core/types";
import { useEffect, useMemo, useRef } from "react";
import texts from "virtual:ui-texts";
import { type DiagramAccess, makeDiagramAccessible } from "./diagram-access.ts";
import {
  elementReadout,
  elementTree,
  lineReadout,
  type TextGroup,
  titleText,
  type ViewElement,
  type ViewLine,
} from "./diagram-text.ts";

const joins = (ends: readonly (readonly [string, string])[], a: string, b: string) =>
  ends.some(([one, other]) => (one === a && other === b) || (one === b && other === a));

/**
 * The text that stands for the LikeC4 diagram of the view, and `attach`, which names the drawn diagram's elements and
 * lines and orders the keyboard's stops in it (see makeDiagramAccessible) until the diagram goes.
 */
export function useDiagramAccess(
  viewId: string,
  name: string,
  relations: readonly (readonly [string, string])[],
): { text: TextGroup[]; attach: (canvas: HTMLElement | null, pan: DiagramAccess["pan"]) => void } {
  const view = useLikeC4View(viewId as LikeC4ViewId);
  const detach = useRef<(() => void) | null>(null);
  useEffect(() => () => detach.current?.(), []);
  return useMemo(() => {
    const words = texts.diagram;
    const elements: ViewElement[] = (view?.nodes ?? []).map((node) => ({
      id: node.id,
      title: titleText(node.title),
      description: RichText.from(node.description).text ?? "",
      parent: node.parent,
      navigateTo: node.navigateTo,
    }));
    const lines: ViewLine[] = (view?.edges ?? []).map((edge) => ({
      id: edge.id,
      source: edge.source,
      target: edge.target,
      label: edge.label,
      dir: edge.dir,
      head: edge.head,
      tail: edge.tail,
    }));
    const readouts = (line: ViewLine) => lineReadout(line, elements, words, joins(relations, line.source, line.target));
    const attach = (canvas: HTMLElement | null, pan: DiagramAccess["pan"]) => {
      detach.current?.();
      detach.current = canvas
        ? makeDiagramAccessible(canvas, {
            name,
            roles: { element: words.element, line: words.line },
            elements: new Map(elements.map((element) => [element.id, elementReadout(element, words)])),
            lines: new Map(lines.map((line) => [line.id, readouts(line)])),
            pan,
          })
        : null;
    };
    const text: TextGroup[] = [
      { heading: words.elements, items: elementTree(elements, words) },
      {
        heading: words.lines,
        items: lines.map((line) => ({
          key: line.id,
          text: lineReadout(line, elements, words, false).label,
          children: [],
        })),
      },
    ];
    return { text, attach };
  }, [view, name, relations]);
}
