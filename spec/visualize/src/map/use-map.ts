import { type MouseEvent, type PointerEvent, useCallback, useEffect, useLayoutEffect, useRef, useState } from "react";
import { between, type Box, type Size, type View, wheelFactor, within, zoomAt } from "./view";

const FLIGHT = 500;
/** How far the pointer moves, in pixels, before a press is a drag and no longer a click. */
const SLACK = 4;

type Press = { x: number; y: number; view: View; isDrag: boolean };

const ease = (t: number): number => (t < 0.5 ? 2 * t * t : 1 - 2 * (1 - t) ** 2);

type Options = {
  world: Box;
  /** The view of the place that the address names. It must stay the same function while the place does. */
  targetOf: (port: Size) => View;
  limitsOf: (view: View, port: Size) => [number, number];
  /** For a picture inside what scrolls: the wheel zooms only with the control or the command key. */
  wheelNeedsKey?: boolean;
};

/** The view of a picture that the reader moves and zooms freely, and that flies to the place the address names. */
export function useMap({ world, targetOf, limitsOf, wheelNeedsKey = false }: Options) {
  const ref = useRef<HTMLDivElement>(null);
  const [port, setPort] = useState<Size>();
  const [view, setView] = useState<View>();
  const latest = useRef<View>(undefined);
  const flight = useRef(0);
  const press = useRef<Press>(undefined);
  /** The place the reader moved away from by hand, to which a new size of the window must not take the map back. */
  const left = useRef<Options["targetOf"]>(undefined);

  const show = useCallback((next: View) => {
    latest.current = next;
    setView(next);
  }, []);

  const flyTo = useCallback(
    (to: View) => {
      cancelAnimationFrame(flight.current);
      const from = latest.current;
      if (from === undefined || matchMedia("(prefers-reduced-motion: reduce)").matches) {
        show(to);
        return;
      }
      const start = performance.now();
      const step = (now: number) => {
        const t = Math.min(1, Math.max(0, (now - start) / FLIGHT));
        show(t === 1 ? to : between(from, to, ease(t)));
        if (t < 1) flight.current = requestAnimationFrame(step);
      };
      flight.current = requestAnimationFrame(step);
    },
    [show],
  );

  useLayoutEffect(() => {
    const element = ref.current;
    if (element === null) return;
    const measure = () => setPort({ width: element.clientWidth, height: element.clientHeight });
    measure();
    const observer = new ResizeObserver(measure);
    observer.observe(element);
    return () => observer.disconnect();
  }, []);

  useLayoutEffect(() => {
    if (port !== undefined && left.current !== targetOf) flyTo(targetOf(port));
    return () => cancelAnimationFrame(flight.current);
  }, [port, targetOf, flyTo]);

  const zoom = useCallback(
    (factor: number, at = { x: 0, y: 0 }) => {
      if (port === undefined || latest.current === undefined) return;
      cancelAnimationFrame(flight.current);
      left.current = targetOf;
      show(within(zoomAt(latest.current, factor, at, limitsOf(latest.current, port)), world));
    },
    [port, limitsOf, targetOf, world, show],
  );

  useEffect(() => {
    const element = ref.current;
    if (element === null) return;
    const onWheel = (event: WheelEvent) => {
      const factor = wheelFactor(event, wheelNeedsKey);
      if (factor === undefined) return;
      event.preventDefault();
      const { left, top, width, height } = element.getBoundingClientRect();
      zoom(factor, { x: event.clientX - left - width / 2, y: event.clientY - top - height / 2 });
    };
    // React listens to wheels passively, which would let the page scroll as well
    element.addEventListener("wheel", onWheel, { passive: false });
    return () => element.removeEventListener("wheel", onWheel);
  }, [zoom, wheelNeedsKey]);

  const handlers = {
    onPointerDown: ({ button, clientX, clientY }: PointerEvent) => {
      if (button !== 0 || latest.current === undefined) return;
      press.current = { x: clientX, y: clientY, view: latest.current, isDrag: false };
    },
    onPointerMove: ({ buttons, clientX, clientY, pointerId, currentTarget }: PointerEvent) => {
      const from = press.current;
      if (from === undefined || buttons === 0) return;
      const moved = { x: clientX - from.x, y: clientY - from.y };
      if (!from.isDrag) {
        if (Math.hypot(moved.x, moved.y) < SLACK) return;
        from.isDrag = true;
        left.current = targetOf;
        cancelAnimationFrame(flight.current);
        from.view = latest.current ?? from.view;
        currentTarget.setPointerCapture(pointerId);
      }
      const { x, y, scale } = from.view;
      show(within({ x: x - moved.x / scale, y: y - moved.y / scale, scale }, world));
    },
    onClickCapture: (event: MouseEvent) => {
      if (press.current?.isDrag) {
        event.preventDefault();
        event.stopPropagation();
      }
      press.current = undefined;
    },
    onDragStart: (event: { preventDefault: () => void }) => event.preventDefault(),
  };

  const flyBack = () => {
    left.current = undefined;
    if (port !== undefined) flyTo(targetOf(port));
  };

  return { ref, port, view, zoom, flyBack, handlers };
}
