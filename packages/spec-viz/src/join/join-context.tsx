import { createContext, type ReactNode, useCallback, useContext, useEffect, useMemo, useState } from "react";
import type { PageJoin } from "../../site/joins.ts";
import { type Chosen, lightsOf, litItems, withChosen } from "./lit.ts";

interface Joins {
  joins: PageJoin[];
  chosen: Chosen;
  choose: (figure: string, key: string | undefined) => void;
}

const nothing: Chosen = new Map();
const JoinContext = createContext<Joins>({ joins: [], chosen: nothing, choose: () => undefined });

/** Holds the item chosen or pointed at in each drawing of the page, so that the drawings joined to it light theirs. */
export function JoinProvider({ joins, children }: { joins: PageJoin[]; children: ReactNode }) {
  const [chosen, setChosen] = useState<Chosen>(nothing);
  const choose = useCallback(
    (figure: string, key: string | undefined) => setChosen((old) => withChosen(old, figure, key)),
    [],
  );
  const value = useMemo(() => ({ joins, chosen, choose }), [joins, chosen, choose]);
  return <JoinContext value={value}>{children}</JoinContext>;
}

/** The keys of the items of the drawing that the items chosen in the drawings joined to it light. */
export function useLit(figure: string): Set<string> {
  const { joins, chosen } = useContext(JoinContext);
  return useMemo(() => litItems(joins, chosen, figure), [joins, chosen, figure]);
}

/**
 * What the item `key` of the drawing lights in the drawings joined from it, and tells the page that `key` is the item
 * chosen in it (none when undefined, or when the drawing goes).
 */
export function useJoinsFrom(figure: string, key: string | undefined) {
  const { joins, choose } = useContext(JoinContext);
  useEffect(() => {
    choose(figure, key);
    return () => choose(figure, undefined);
  }, [choose, figure, key]);
  return useMemo(() => lightsOf(joins, figure, key), [joins, figure, key]);
}

/** The joins by which the items of the drawing light the items of other drawings of the page. */
export function useJoinsOf(figure: string): PageJoin[] {
  const { joins } = useContext(JoinContext);
  return useMemo(() => joins.filter((join) => join.from === figure), [joins, figure]);
}
