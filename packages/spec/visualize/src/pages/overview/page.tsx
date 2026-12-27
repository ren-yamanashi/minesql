import { useRoute } from "../../route/route";
import { bytesOf } from "./bytes";
import { BytesLevel } from "./bytes-level";
import { TreeMap } from "./map/map";
import { nodeHref, placeOf } from "./place";
import { kindOf, sampleTree } from "./sample";
import "./overview.css";

export default function OverviewPage() {
  const route = useRoute();
  const { node, steps } = placeOf(route);
  const last = steps.at(-1);
  if (node === undefined || last === undefined) {
    return (
      <div className="overview">
        <p className="overview-lead">
          1 つの B+Tree が 1
          つのインデックスになる。ノードを押すか、ホイールで拡大すると、その中を見られる。ドラッグで動かせる
        </p>
        <TreeMap node={node} />
      </div>
    );
  }
  const trail = [
    { title: "ツリー全体", href: nodeHref(route) },
    { title: `${kindOf(sampleTree, node)} (ページ ${node.page})`, href: nodeHref(route, node.id) },
    ...steps.map((step, at) => ({
      title: bytesOf(step, node).title,
      href: nodeHref(route, node.id, steps.slice(0, at + 1)),
    })),
  ];
  return (
    <div className="overview">
      <nav className="overview-trail" aria-label="見ている場所">
        {trail.map(({ title, href }, at) => (
          <a key={href} href={href} aria-current={at === trail.length - 1 ? "page" : undefined}>
            {title}
          </a>
        ))}
      </nav>
      <BytesLevel node={node} steps={steps} bytes={bytesOf(last, node)} />
    </div>
  );
}
