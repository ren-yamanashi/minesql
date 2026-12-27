import { useLayoutEffect, useRef, useState } from "react";
import { mixScenes, type Scene } from "./layout";

const MOVE_MS = 700;

const easeInOut = (t: number): number => (t < 0.5 ? 2 * t * t : 1 - (2 - 2 * t) ** 2 / 2);

/** The scene to draw now, on the way from the scene drawn before to the given one. */
export function useMovingScene(target: Scene): Scene {
  const [shown, setShown] = useState(target);
  const drawn = useRef(target);
  // Before the paint, or the new tree would show once in its final place
  useLayoutEffect(() => {
    const from = drawn.current;
    if (from === target) return;
    const draw = (scene: Scene) => {
      drawn.current = scene;
      setShown(scene);
    };
    if (window.matchMedia("(prefers-reduced-motion: reduce)").matches) {
      draw(target);
      return;
    }
    draw(mixScenes(from, target, 0));
    const start = performance.now();
    let request = requestAnimationFrame(function tick(now) {
      const t = Math.min(1, Math.max(0, now - start) / MOVE_MS);
      draw(t === 1 ? target : mixScenes(from, target, easeInOut(t)));
      if (t < 1) request = requestAnimationFrame(tick);
    });
    return () => cancelAnimationFrame(request);
  }, [target]);
  return shown;
}
