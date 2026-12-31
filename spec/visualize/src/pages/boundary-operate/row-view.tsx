import type { ReactNode } from "react";
import type { IndexRecord } from "./server";

export const classOf = (...names: (string | false | undefined)[]): string => names.filter(Boolean).join(" ");

type Props = { record: IndexRecord; isBeyond?: boolean; className?: string; children?: ReactNode };

/** A record of the index, or the row of one: its a above its b. */
export function Row({ record: { a, b }, isBeyond = false, className, children }: Props) {
  return (
    <li className={classOf("boundary-row", isBeyond && "is-beyond", className)}>
      <strong>{a}</strong>
      <small>{b}</small>
      {children}
    </li>
  );
}
