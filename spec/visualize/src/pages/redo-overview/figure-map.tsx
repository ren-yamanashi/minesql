import { memo } from "react";
import { parseHash, useRoute } from "../../route/route";
import { PANEL } from "../overview/map/nest";
import { PanelMap } from "../overview/map/panel-map";
import { type At, type FigureLevels, placeHref, placeOf } from "./figure-levels";
import { FigureView } from "./figure-view";
import "../overview/overview.css";
import "./page.css";

type Props = {
  map: FigureLevels;
  /** What each part with a name is, by its name. */
  texts: Record<string, string>;
};

/** Drawn again only for another place, since the map moves many times a second. */
const Sheet = memo(
  function Sheet({ place, map, texts }: At & Props) {
    const { title, figure } = map.levelOf(place);
    return (
      <>
        <h2>{title}</h2>
        <p className="redo-lead">{texts[title]}</p>
        <FigureView figure={figure} size={PANEL} place={place} texts={texts} />
      </>
    );
  },
  (before, after) => before.place.join("/") === after.place.join("/"),
);

/** The pictures of a page as a map: coming closer to a box shows what is inside. */
export function FigureMap({ map, texts }: Props) {
  const { size, levelOf, panels, panelAt, reached, panelOf } = map;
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
        wholeOf={() => <FigureView figure={levelOf([]).figure} size={size} place={NO_PLACE} texts={texts} />}
        sheetOf={({ place }) => <Sheet place={place} map={map} texts={texts} />}
      />
    </div>
  );
}

// The same array every time, so that the whole picture is not drawn again while the map moves
const NO_PLACE: string[] = [];
