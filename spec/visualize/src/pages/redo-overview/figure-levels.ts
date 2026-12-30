import type { Box, Size } from "../../map/view";
import { href, parseHash, type Route } from "../../route/route";
import { nest, type Opening } from "../overview/map/nest";
import type { Figure } from "./figure";

const AROUND = 16;

/** What a place shows: its title and its picture. */
export type Level = { title: string; figure: Figure };

export type At = { place: string[] };

const keyOf = ({ place }: At): string => place.join("/");

export const placeOf = (route: Route): string[] =>
  (route.params.get("at") ?? "").split("/").filter((name) => name !== "");

export const placeHref = (route: Route, place: readonly string[] = []): string =>
  href(route.page, { at: place.length === 0 ? undefined : place.join("/") });

/**
 * The map of the pictures of a page.
 * `levels` has every place by the names of the boxes gone into, with "" for the whole picture, which is drawn at `size`.
 */
export function figureLevels(levels: Record<string, Level>, size: Size) {
  const world: Box = {
    x: -AROUND,
    y: -AROUND,
    width: size.width + 2 * AROUND,
    height: size.height + 2 * AROUND,
  };

  const levelOf = (place: readonly string[]): Level => levels[place.join("/")];

  /** The boxes of the picture of a place that open, which the picture itself names. */
  const openingsOf = ({ place }: At): Opening<At>[] =>
    levelOf(place).figure.boxes.flatMap(({ opens, x, y, width, height }) =>
      opens === undefined ? [] : [{ at: { place: [...place, opens] }, box: { x, y, width, height } }],
    );

  const panels = nest<At>({ world, roots: openingsOf({ place: [] }), openingsOf, keyOf });

  /** The panel that the place names, or the last one on the way to it that is there. */
  const panelAt = (place: readonly string[]) => panels.panelAt(place.map((_, at) => place.slice(0, at + 1).join("/")));

  /** The place an address names, as far as there are panels on the way to it. */
  const reached = (hash: string): string[] => panelAt(placeOf(parseHash(hash)))?.place ?? [];

  const panelOf = (hash: string) => panelAt(reached(hash));

  return { levels, size, world, levelOf, panels, panelAt, reached, panelOf };
}

export type FigureLevels = ReturnType<typeof figureLevels>;
