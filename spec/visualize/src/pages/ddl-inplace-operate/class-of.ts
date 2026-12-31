import type { Focus } from "./simulate/trace";

export const classOf = (...names: (string | false | undefined)[]): string => names.filter(Boolean).join(" ");
export const isAt = (focus: Focus, part: NonNullable<Focus["parts"]>[number]): boolean =>
  focus.parts?.includes(part) ?? false;
