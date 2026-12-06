import type { CSSProperties, ReactNode } from "react";

/** A mark drawn for the eye only (an arrow, a dot), which screen readers skip. */
export function Decor({
  className,
  style,
  children,
}: {
  className?: string;
  style?: CSSProperties;
  children?: ReactNode;
}) {
  return (
    <span className={className} style={style} aria-hidden>
      {children}
    </span>
  );
}

/**
 * A drawing for the eye only, under a control that does what it shows and is named for it: the keyboard and screen
 * readers skip the drawing, and go to the control.
 */
export function DecorDrawing({ className, children }: { className?: string; children: ReactNode }) {
  return (
    <div className={className} aria-hidden inert>
      {children}
    </div>
  );
}

/** Text that screen readers read and the screen does not show; `live` text is read again each time it changes. */
export function HiddenText({ live = false, children }: { live?: boolean; children: ReactNode }) {
  return (
    <span className="visually-hidden" aria-live={live ? "polite" : undefined}>
      {children}
    </span>
  );
}
