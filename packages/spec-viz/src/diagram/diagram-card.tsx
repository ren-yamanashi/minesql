import { type LikeC4ViewId, useLikeC4View } from "likec4:react";
import { type CSSProperties, useLayoutEffect, useRef, useState } from "react";
import { Figure } from "../ui/figure.tsx";
import { Diagram, type DiagramProps, fitPadding } from "./diagram.tsx";
import { fittedHeight } from "./readable.ts";

/**
 * The card of a page's diagram. With `fitted`, the card is no taller than the diagram drawn across it (see
 * fittedHeight), measured again as the card's width changes. With `screen`, the card fills the screen below the page's
 * head, for a page that shows nothing else.
 */
export function DiagramCard({
  fitted = false,
  screen = false,
  ...props
}: DiagramProps & { fitted?: boolean; screen?: boolean }) {
  const card = useRef<HTMLElement>(null);
  const view = useLikeC4View(props.viewId as LikeC4ViewId);
  const [size, setSize] = useState<{ width: number; edges: number }>();
  useLayoutEffect(() => {
    const element = card.current;
    if (!fitted || !element) return;
    // The borders are inside the card's height, outside the pane the diagram is fitted to.
    const measure = () => setSize({ width: element.clientWidth, edges: element.offsetHeight - element.clientHeight });
    measure();
    const observer = new ResizeObserver(measure);
    observer.observe(element);
    return () => observer.disconnect();
  }, [fitted]);
  const height = fitted && view && size ? fittedHeight(view.bounds, size.width, fitPadding) + size.edges : undefined;
  return (
    <Figure
      className={["diagram-card", fitted && "fitted", screen && "screen"].filter(Boolean).join(" ")}
      name={props.name}
      ref={card}
      style={height === undefined ? undefined : ({ "--fitted-height": `${height}px` } as CSSProperties)}
    >
      <Diagram {...props} />
    </Figure>
  );
}
