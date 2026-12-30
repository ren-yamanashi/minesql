import { useRoute } from "../../route/route";
import { LayoutView } from "../layouts/layout-view";
import { levelsOf, lowestLayout } from "./levels";
import { RuleList } from "./rule-list";
import "./page.css";

export default function RedoLayoutsPage() {
  const { params } = useRoute();
  const named = (name: string) => params.get(name) ?? undefined;
  const place = { type: named("type"), open: named("open"), field: named("field") };
  return (
    <div className="redo-layouts">
      <LayoutView levels={levelsOf(place)} />
      <RuleList layout={lowestLayout(place)} />
    </div>
  );
}
