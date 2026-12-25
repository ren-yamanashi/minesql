import { useLayoutEffect, useRef, useState, type RefObject } from "react";

/** The width of an element in pixels, but at least `min`. */
export function useWidth(min: number): [RefObject<HTMLDivElement | null>, number] {
  const ref = useRef<HTMLDivElement>(null);
  const [width, setWidth] = useState(min);
  useLayoutEffect(() => {
    const element = ref.current;
    if (element === null) return;
    const observer = new ResizeObserver(() => setWidth(Math.max(min, element.clientWidth)));
    observer.observe(element);
    setWidth(Math.max(min, element.clientWidth));
    return () => observer.disconnect();
  }, [min]);
  return [ref, width];
}
