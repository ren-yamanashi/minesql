import type { ReactNode, Ref } from "react";

interface FigureProps {
  className?: string;
  /** What the drawing is called; a screen reader reads it on entering the drawing. */
  name: string;
  ref?: Ref<HTMLElement>;
  children: ReactNode;
}

/** A drawing (a diagram, a flowchart, a stage), named for screen readers. */
export function Figure({ className, name, ref, children }: FigureProps) {
  return (
    <figure className={className} aria-label={name} ref={ref}>
      {children}
    </figure>
  );
}
