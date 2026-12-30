import { SESSIONS } from "./scale";
import type { Pointer, Server } from "./server";

/** The class with the color of the transaction, by the session that it is in progress in. */
export function colorOf({ sessions }: Server, id: number): string {
  const session = SESSIONS.find((one) => sessions[one]?.id === id);
  return session === undefined ? "is-ended" : `is-by-${session}`;
}

export const focusClass = (isFocused: boolean): string => (isFocused ? " is-focused" : "");

export const pointerText = ({ segment, page, at }: Omit<Pointer, "kind">): string =>
  `${segment + 1}-${page} の ${at + 1}`;
