import type { ReactNode } from "react";
import { classOf } from "../boundary-operate/row-view";
import type { Row } from "./server";

type Props = { row: Row; className?: string; children?: ReactNode };

/** A row, or a record of the clustered index: its id above its a. */
export function Cell({ row: { id, a }, className, children }: Props) {
  return (
    <li className={classOf("boundary-row", className)}>
      <strong>{id}</strong>
      <small>{a}</small>
      {children}
    </li>
  );
}
