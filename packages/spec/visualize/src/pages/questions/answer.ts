import type { ReactNode } from "react";

/** A rule, or one part of it, that settles a case further. */
export type Detail = { rule: string; part?: string; figure?: ReactNode };

export type Case = {
  id: string;
  when: string;
  then: string;
  figure: ReactNode;
  effect: string;
  details: Detail[];
  /** The title of the example of the simulation that takes this case. */
  simulation?: string;
  /** The id of the question that goes on from this case. */
  next?: string;
};

export type Answer = {
  /** What has to be known before what `ask` asks. */
  lead?: ReactNode;
  ask: string;
  cases: Case[];
  /** The rules that hold in every case. */
  common: string[];
};

export const rulesOf = ({ cases, common }: Answer): string[] => [
  ...cases.flatMap(({ details }) => details.map(({ rule }) => rule)),
  ...common,
];
