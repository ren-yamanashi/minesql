import type { ReactNode } from "react";

type PartProps = { x: number; y: number; width: number; height?: number; href?: string; kind?: string };

/** A box of the page, which is a link when its bytes can be looked into. */
export function Part({ x, y, width, height = 42, href, kind = "", children }: PartProps & { children: ReactNode }) {
  return (
    <a className={`overview-part ${kind}${href === undefined ? "" : " is-open"}`} href={href}>
      <g transform={`translate(${x} ${y})`}>
        <rect width={width} height={height} rx="4" />
        {children}
      </g>
    </a>
  );
}
