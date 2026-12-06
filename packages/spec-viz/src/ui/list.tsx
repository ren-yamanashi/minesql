import type { ReactNode } from "react";

/** An ordered list, named for screen readers. */
export function NamedList({ className, name, children }: { className?: string; name: string; children: ReactNode }) {
  return (
    <ol className={className} aria-label={name}>
      {children}
    </ol>
  );
}

/** An item of a list of steps; screen readers tell the `current` one, the step the page is at. */
export function StepItem({
  className,
  current,
  children,
}: {
  className?: string;
  current: boolean;
  children: ReactNode;
}) {
  return (
    <li className={className} aria-current={current ? "step" : undefined}>
      {children}
    </li>
  );
}
