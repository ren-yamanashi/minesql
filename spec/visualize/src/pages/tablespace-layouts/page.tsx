import { useRoute } from "../../route/route";
import { LayoutView } from "../layouts/layout-view";
import { levelsOf } from "./levels";

export default function TablespaceLayoutsPage() {
  const { params } = useRoute();
  const place = (name: string) => params.get(name) ?? undefined;
  return <LayoutView levels={levelsOf({ page: place("page"), open: place("open"), field: place("field") })} />;
}
