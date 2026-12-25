import { useRoute } from "../../route/route";
import { Detail } from "./detail";
import { Entry } from "./entry";
import { layoutModel } from "./layout-model";
import { mapOf } from "./map";
import { holdings, layoutHref, nameOf, nestings } from "./view";
import "./layouts.css";

const order = mapOf(layoutModel, nestings, holdings).map((node) => node.id);

export default function LayoutsPage() {
  const route = useRoute();
  const id = route.params.get("layout") ?? undefined;
  const layout = id === undefined ? undefined : layoutModel.layouts[id];
  return (
    <div className="layouts-page">
      <nav className="layouts-nav" aria-label="配置">
        <a href={layoutHref(route, undefined)} aria-current={layout === undefined ? "true" : undefined}>
          入れ子の図
        </a>
        {order.map((other) => (
          <a key={other} href={layoutHref(route, other)} aria-current={other === id ? "true" : undefined}>
            {nameOf(other)}
          </a>
        ))}
      </nav>
      {id !== undefined && layout === undefined && (
        <p className="layouts-missing">「{id}」という配置はモデルにありません</p>
      )}
      {id !== undefined && layout !== undefined ? <Detail key={id} id={id} layout={layout} /> : <Entry />}
    </div>
  );
}
