import { parseHash, useRoute } from "../../route/route";
import { PanelMap } from "../overview/map/panel-map";
import { panelAt, panels, placeHref, placeOf, size, titleOf } from "./levels";
import { Sheet } from "./sheet";
import { WholeLevel } from "./whole-level";
import "../overview/overview.css";
import "./page.css";

/** The place an address names, as far as there are panels on the way to it. */
const reached = (hash: string): string[] => panelAt(placeOf(parseHash(hash)))?.place ?? [];

const panelOf = (address: string) => panelAt(reached(address));

/** The pool as a map: coming closer to the pool, to a list of it and to a block of the list shows what is inside. */
export default function BufferOverviewPage() {
  const route = useRoute();
  const addressOf = (hash: string) => placeHref(route, reached(hash));
  return (
    <div className="overview buffer-overview">
      <PanelMap
        panels={panels}
        size={size}
        address={placeHref(route, panelAt(placeOf(route))?.place)}
        addressOf={(link) => (parseHash(link).page === route.page ? addressOf(link) : undefined)}
        panelOf={panelOf}
        whole={{ title: "全体", href: placeHref(route) }}
        trailOf={({ place }) =>
          place.map((_, at) => ({
            title: titleOf(place.slice(0, at + 1)),
            href: placeHref(route, place.slice(0, at + 1)),
          }))
        }
        wholeOf={() => <WholeLevel />}
        sheetOf={({ place }) => <Sheet place={place} />}
      />
    </div>
  );
}
