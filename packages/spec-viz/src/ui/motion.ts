/** The value of a motion token (src/styles/motion.css), such as `700ms` for `flight`. */
function token(name: "flight" | "autoplay" | "scroll"): string {
  return getComputedStyle(document.documentElement).getPropertyValue(`--motion-${name}`).trim();
}

/** A CSS time (`700ms`, `0.6s`) in milliseconds; 0 for anything else. */
export function milliseconds(time: string): number {
  const match = /^(-?[\d.]+)(ms|s)$/.exec(time.trim());
  if (!match?.[1]) return 0;
  const value = Number(match[1]);
  return match[2] === "s" ? value * 1000 : value;
}

/** How long an envelope flies; 0 when nothing should move. */
export const flightMilliseconds = (): number => milliseconds(token("flight"));

/** Whether a playback may step on its own. */
export const autoplays = (): boolean => token("autoplay") !== "off";

/** How a script scrolls something into view. */
export const scrollBehavior = (): ScrollBehavior => (token("scroll") === "smooth" ? "smooth" : "auto");
