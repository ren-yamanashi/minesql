import { createContext, useContext } from "react";
import { hrefWith, useRoute } from "../../route/route";

export type Selection = { step?: string; select: (step: string | undefined) => void };

const SelectionContext = createContext<Selection>({ select: () => {} });

export const SelectionProvider = SelectionContext.Provider;
export const useSelection = (): Selection => useContext(SelectionContext);

/**
 * The step the route names with `step`. Selecting replaces the entry of the history, so that the browser's
 * back button returns to the flow the reader came from and not to each step selected on the way.
 */
export function useRouteSelection(): Selection {
  const route = useRoute();
  const select = (step: string | undefined): void => {
    window.history.replaceState(null, "", hrefWith(route, { step }));
    // replaceState fires no hashchange, which useRoute listens to
    window.dispatchEvent(new HashChangeEvent("hashchange"));
  };
  return { step: route.params.get("step") ?? undefined, select };
}
