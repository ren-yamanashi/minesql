/** Calls `onFrame` with a progress running from `from` to `to` over `duration` milliseconds, once per frame. */
export function animate(from: number, to: number, duration: number, onFrame: (progress: number) => void) {
  return new Promise<void>((resolve) => {
    const start = performance.now();
    const step = (now: number) => {
      const t = Math.min(1, (now - start) / duration);
      onFrame(from + (to - from) * t);
      if (t < 1) requestAnimationFrame(step);
      else resolve();
    };
    requestAnimationFrame(step);
  });
}
