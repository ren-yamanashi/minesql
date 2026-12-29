import { memo } from "react";
import { parseHash, useRoute } from "../../route/route";
import { PANEL } from "../overview/map/nest";
import { PanelMap } from "../overview/map/panel-map";
import { FigureView } from "./figure-view";
import { type At, levelOf, panelAt, panels, placeHref, placeOf, size } from "./levels";
import { partTexts } from "./parts";
import "../overview/overview.css";
import "./page.css";

/** The place an address names, as far as there are panels on the way to it. */
const reached = (hash: string): string[] => panelAt(placeOf(parseHash(hash)))?.place ?? [];

const panelOf = (address: string) => panelAt(reached(address));

/** Drawn again only for another place, since the map moves many times a second. */
const Sheet = memo(
  function Sheet({ place }: At) {
    const { title, figure } = levelOf(place);
    return (
      <>
        <h2>{title}</h2>
        <p className="redo-lead">{partTexts[title]}</p>
        <FigureView figure={figure} size={PANEL} place={place} />
      </>
    );
  },
  (before, after) => before.place.join("/") === after.place.join("/"),
);

/** The way of a change to the disk as a map: coming closer to a box of it shows what is inside. */
export default function RedoOverviewPage() {
  const route = useRoute();
  const addressOf = (hash: string) => placeHref(route, reached(hash));
  return (
    <div className="overview redo-overview">
      <PanelMap
        panels={panels}
        size={size}
        address={placeHref(route, panelAt(placeOf(route))?.place)}
        addressOf={(link) => (parseHash(link).page === route.page ? addressOf(link) : undefined)}
        panelOf={panelOf}
        whole={{ title: levelOf([]).title, href: placeHref(route) }}
        trailOf={({ place }) =>
          place.map((_, at) => ({
            title: levelOf(place.slice(0, at + 1)).title,
            href: placeHref(route, place.slice(0, at + 1)),
          }))
        }
        wholeOf={() => <FigureView figure={levelOf([]).figure} size={size} place={NO_PLACE} />}
        sheetOf={({ place }) => <Sheet place={place} />}
      />
    </div>
  );
}

// The same array every time, so that the whole picture is not drawn again while the map moves
const NO_PLACE: string[] = [];
