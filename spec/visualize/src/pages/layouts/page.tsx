import { useRoute } from "../../route/route";
import { LayoutView } from "./layout-view";
import { levelsOf } from "./levels";

export default function LayoutsPage() {
  const { params } = useRoute();
  const place = (name: string) => params.get(name) ?? undefined;
  return <LayoutView levels={levelsOf({ layout: place("layout"), within: place("within"), field: place("field") })} />;
}
