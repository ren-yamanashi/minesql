import { type Box, fit, meets, type Size, type View, visible } from "../../../map/view";

/** The size at which every panel is laid out, before it shrinks into the box that opens it. */
export const PANEL: Size = { width: 1120, height: 760 };

/** Room beside a panel for the buttons and the small picture, in pixels. */
const SIDE = 250;
/** The sizes of a panel, as shares of the largest that fits the window, at which it starts to show and is shown in full. */
const FADE = { from: 0.4, to: 0.5 };
/** A picture larger than this is behind the panels inside it, and its edges would be as wide as the window. */
const MOST = 60;

/** A box of a picture that shows what is inside it when the reader comes closer. */
export type Opening<At> = { at: At; box: Box };

/** What is inside a box of the whole picture or of another panel. */
export type Panel<At> = At & {
  /** The box that opens it, and the panel in the middle of the box, both in units of the whole picture. */
  cover: Box;
  inside: Box;
};

export type Shown<At> = Panel<At> & { detail: number };

function panelIn<At>(at: At, cover: Box): Panel<At> {
  const scale = Math.min(cover.width / PANEL.width, cover.height / PANEL.height);
  const [width, height] = [PANEL.width * scale, PANEL.height * scale];
  return {
    ...at,
    cover,
    inside: {
      x: cover.x + (cover.width - width) / 2,
      y: cover.y + (cover.height - height) / 2,
      width,
      height,
    },
  };
}

export const fitPanel = ({ inside }: { inside: Box }, port: Size): View => fit(inside, port, SIDE);

/** How large the panel is drawn, where 1 is the largest that fits the window. */
export const shareOf = (panel: { inside: Box }, { scale }: View, port: Size): number =>
  scale / fitPanel(panel, port).scale;

/** Whether the whole picture is drawn, which is left out when the window is deep in a panel. */
export const isWholeShown = ({ scale }: View): boolean => scale <= MOST;

type Pictures<At> = {
  world: Box;
  /** The boxes of the whole picture that open, in its units. */
  roots: Opening<At>[];
  /** The boxes of a panel that open, in the units of the panel. */
  openingsOf: (at: At) => Opening<At>[];
  /** Names a place, so that the name of a place inside another starts with the name of the other and a slash. */
  keyOf: (at: At) => string;
};

/** The panels of a picture, each in the box that opens it, to any depth. */
export function nest<At>({ world, roots, openingsOf, keyOf }: Pictures<At>) {
  const rootPanels = roots.map(({ at, box }) => panelIn(at, box));

  function panelsIn(panel: Panel<At>): Panel<At>[] {
    const { inside } = panel;
    const scale = inside.width / PANEL.width;
    return openingsOf(panel).map(({ at, box }) =>
      panelIn(at, {
        x: inside.x + box.x * scale,
        y: inside.y + box.y * scale,
        width: box.width * scale,
        height: box.height * scale,
      }),
    );
  }

  /** The panel at the end of the way, which names every panel from the outermost, or the last one on the way that is there. */
  function panelAt(way: readonly string[]): Panel<At> | undefined {
    let panel = rootPanels.find((one) => keyOf(one) === way[0]);
    for (let at = 1; panel !== undefined && at < way.length; at += 1) {
      const next = panelsIn(panel).find((one) => keyOf(one) === way[at]);
      if (next === undefined) return panel;
      panel = next;
    }
    return panel;
  }

  /** The panels in the window that are large enough to see, each after the one that it is in. */
  function shownPanels(view: View, port: Size): Shown<At>[] {
    const seen = visible(view, port);
    const open = (panels: Panel<At>[]): Shown<At>[] =>
      panels.flatMap((panel) => {
        const share = shareOf(panel, view, port);
        if (share <= FADE.from || !meets(panel.cover, seen)) return [];
        const detail = Math.min(1, (share - FADE.from) / (FADE.to - FADE.from));
        const isBehind = (panel.inside.width / PANEL.width) * view.scale > MOST;
        return [...(isBehind ? [] : [{ ...panel, detail }]), ...open(panelsIn(panel))];
      });
    return open(rootPanels);
  }

  /** The scales the reader can zoom to: from a bit less than the whole picture to well into the last panel in sight. */
  function limitsOf(view: View, port: Size): [number, number] {
    const whole = fit(world, port).scale;
    const deepest = shownPanels(view, port).map((panel) => fitPanel(panel, port).scale);
    return [whole * 0.8, Math.max(whole, ...deepest) * 16];
  }

  /** Whether the panel is the other one or somewhere inside it. */
  const isWithin = (panel: Panel<At>, other: Panel<At>): boolean => `${keyOf(panel)}/`.startsWith(`${keyOf(other)}/`);

  /** The panel that fills the middle of the window, which is where the reader is. */
  function panelInMiddle(shown: Shown<At>[], { x, y }: View): Shown<At> | undefined {
    return shown.findLast(({ cover, detail }) => detail === 1 && meets(cover, { x, y, width: 0, height: 0 }));
  }

  return { world, panelAt, shownPanels, limitsOf, isWithin, panelInMiddle, keyOf };
}

export type Nest<At> = ReturnType<typeof nest<At>>;
