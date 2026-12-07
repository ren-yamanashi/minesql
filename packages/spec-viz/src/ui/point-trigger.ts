type Handler = (event: { currentTarget: Element }) => void;

/** The props of an element that tell what the mouse and the focus do with it. */
export interface TriggerProps {
  tabIndex?: number;
  onMouseEnter?: Handler;
  onMouseLeave?: Handler;
  onFocus?: Handler;
  onBlur?: Handler;
}

/**
 * The props that call `onPoint` with true when the element comes under the mouse or takes the focus, and with false
 * when it leaves or loses it. The element is made to take the focus.
 */
export function pointTrigger(onPoint: (pointed: boolean) => void): TriggerProps {
  return {
    tabIndex: 0,
    onMouseEnter: () => onPoint(true),
    onMouseLeave: () => onPoint(false),
    onFocus: () => onPoint(true),
    onBlur: () => onPoint(false),
  };
}

/** The props of both, a handler of both calling the one of each in turn. */
export function bothTriggers(first: TriggerProps, second: TriggerProps): TriggerProps {
  const handlers = ["onMouseEnter", "onMouseLeave", "onFocus", "onBlur"] as const;
  const merged: TriggerProps = { ...first, ...second };
  for (const name of handlers) {
    const [one, other] = [first[name], second[name]];
    if (one && other) {
      merged[name] = (event: { currentTarget: Element }) => {
        one(event);
        other(event);
      };
    }
  }
  return merged;
}
