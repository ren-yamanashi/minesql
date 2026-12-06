import { type RefObject, useEffect, useRef, useState } from "react";
import { useScheme } from "../scheme/use-scheme.ts";
import { pageChanged } from "../transition/zoom.ts";
import { raiseSubgraphTitles, renderFlowchart } from "./mermaid-svg.ts";

interface Mermaid {
  /** How many times the diagram has been drawn: it is drawn again in the colors of the other scheme. */
  drawn: number;
  /** Why mermaid could not draw the diagram. */
  failed?: unknown;
}

/**
 * Draws the mermaid diagram `source` into `canvas` in the colors of the site's scheme, and again when the scheme
 * changes. `onDrawn` is called with the drawn SVG before the browser shows it.
 */
export function useMermaid(
  source: string,
  canvas: RefObject<HTMLElement | null>,
  onDrawn?: (svg: SVGSVGElement) => void,
): Mermaid {
  const scheme = useScheme();
  const [drawn, setDrawn] = useState(0);
  const [failed, setFailed] = useState<unknown>();
  const drawnCallback = useRef(onDrawn);
  useEffect(() => {
    drawnCallback.current = onDrawn;
  });

  useEffect(() => {
    let live = true;
    // Loading and drawing mermaid during the zoom from the overview drops the zoom's frames.
    pageChanged()
      .then(() => (live ? renderFlowchart(source, scheme) : undefined))
      .then(
        (svg) => {
          if (!live || svg === undefined || !canvas.current) return;
          canvas.current.innerHTML = svg;
          const element = canvas.current.querySelector("svg");
          if (element) raiseSubgraphTitles(element);
          if (element) drawnCallback.current?.(element);
          setDrawn((times) => times + 1);
        },
        (error: unknown) => {
          if (live) setFailed(error);
        },
      );
    return () => {
      live = false;
    };
  }, [source, scheme, canvas]);

  return failed === undefined ? { drawn } : { drawn, failed };
}
