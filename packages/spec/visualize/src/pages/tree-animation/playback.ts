import { useEffect, useLayoutEffect, useRef, useState } from "react";
import { hrefWith, type Route } from "../../route/route";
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

export function stepOf(route: Route, count: number): number {
  const step = Number(route.params.get("step") ?? 0);
  return Number.isInteger(step) ? Math.min(Math.max(step, 0), count) : 0;
}

/** Replaces the entry of the history, so that going back leaves the example and not only the step. */
export function goToStep(route: Route, step: number): void {
  window.location.replace(hrefWith(route, { step: String(step) }));
}

/** Goes to the next step after each interval until the last one. */
export function usePlayback(route: Route, step: number, count: number, intervalMs: number) {
  const [playing, setPlaying] = useState(false);
  const active = playing && step < count;
  useEffect(() => {
    if (!active) return;
    const timer = setTimeout(() => {
      goToStep(route, step + 1);
      if (step + 1 === count) setPlaying(false);
    }, intervalMs);
    return () => clearTimeout(timer);
  }, [active, route.page, route.params.toString(), step, count, intervalMs]);

  const toggle = () => {
    if (!active && step === count) goToStep(route, 0);
    setPlaying(!active);
  };
  const go = (next: number) => {
    setPlaying(false);
    goToStep(route, Math.min(Math.max(next, 0), count));
  };
  return { playing: active, toggle, go };
}
