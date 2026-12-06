/** How long an envelope flies from its sender's card to its receiver's. */
export const flightMilliseconds = 700;

/**
 * Flies the envelope, already put where it lands, in from `offset` pixels to its left (negative: to its right). An
 * envelope a participant sends to itself goes round over the card instead.
 */
export function flight(envelope: HTMLElement, offset: number, self: boolean): void {
  if (matchMedia("(prefers-reduced-motion: reduce)").matches) return;
  const keyframes: Keyframe[] = self
    ? [
        { transform: "translate(0, 0) scale(0.7)", opacity: 0 },
        { transform: "translate(48px, 18px) rotate(10deg)", opacity: 1 },
        { transform: "translate(0, 36px) rotate(0deg)" },
        { transform: "translate(-48px, 18px) rotate(-10deg)" },
        { transform: "translate(0, 0)" },
      ]
    : [
        { transform: `translateX(${offset}px) scale(0.8)`, opacity: 0.3 },
        { transform: "translateX(0) scale(1)", opacity: 1 },
      ];
  envelope.animate(keyframes, { duration: flightMilliseconds, easing: "cubic-bezier(0.3, 0.7, 0.3, 1)" });
}
