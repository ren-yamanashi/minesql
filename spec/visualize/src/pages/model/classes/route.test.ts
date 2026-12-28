import { describe, expect, it } from "vite-plus/test";
import { connect, facing, isOnEdge, leaves, pointAt, portNear, shareAt, type Side, slide, tidy } from "./route";

const box = (x: number, y: number) => ({ x, y, width: 100, height: 40 });
const sides: Side[] = ["top", "bottom", "left", "right"];
const isSquare = (points: { x: number; y: number }[]): boolean =>
  points.slice(1).every(({ x, y }, at) => x === points[at].x || y === points[at].y);

describe("connect", () => {
  const pairs = sides.flatMap((from) => sides.map((to): [Side, Side] => [from, to]));

  it.each(pairs)("goes from %s to %s with level and upright parts, out of both boxes", (from, to) => {
    // GIVEN: the other box on each side of the first
    const ends = [
      { x: 300, y: 200 },
      { x: -300, y: 200 },
      { x: 300, y: -200 },
      { x: -300, y: -200 },
    ];

    // WHEN
    const lines = ends.map((point) => connect({ point: { x: 0, y: 0 }, side: from }, { point, side: to }));

    // THEN
    expect(lines.filter((points) => !isSquare(points) || !leaves(points, from, to))).toEqual([]);
    expect(lines.map((points) => [points[0], points.at(-1)])).toEqual(ends.map((point) => [{ x: 0, y: 0 }, point]));
  });

  it("does not turn between two points above each other", () => {
    // GIVEN
    const from = { point: { x: 50, y: 40 }, side: "bottom" as const };
    const to = { point: { x: 50, y: 200 }, side: "top" as const };

    // WHEN
    const points = connect(from, to);

    // THEN
    expect(points).toEqual([from.point, to.point]);
  });
});

describe("facing", () => {
  it.each([
    [box(20, 200), ["bottom", "top"]],
    [box(20, -200), ["top", "bottom"]],
    [box(300, 10), ["right", "left"]],
    [box(-300, 10), ["left", "right"]],
  ])("takes the sides that face each other: %o", (other, expected) => {
    // GIVEN
    const one = box(0, 0);

    // WHEN
    const ports = facing(one, other);

    // THEN
    expect(ports.map(({ side }) => side)).toEqual(expected);
  });
});

describe("portNear", () => {
  it.each([
    [
      { x: 50, y: 60 },
      { side: "bottom", point: { x: 50, y: 40 } },
    ],
    [
      { x: 200, y: 20 },
      { side: "right", point: { x: 100, y: 20 } },
    ],
    [
      { x: 0, y: -30 },
      { side: "top", point: { x: 6, y: 0 } },
    ],
  ])("is on the edge that is closest to %o, and not in a corner", (point, expected) => {
    // WHEN
    const port = portNear(box(0, 0), point);

    // THEN
    expect(port).toEqual(expected);
  });
});

describe("slide", () => {
  const [from, to] = [box(0, 0), box(200, 200)];
  const points = [
    { x: 50, y: 40 },
    { x: 50, y: 120 },
    { x: 250, y: 120 },
    { x: 250, y: 200 },
  ];

  it("moves a part between two turns, and leaves the ends", () => {
    // WHEN
    const slid = slide(points, 1, { x: 30, y: 25 }, from, to);

    // THEN
    expect(slid.map(({ y }) => y)).toEqual([40, 145, 145, 200]);
    expect(slid.map(({ x }) => x)).toEqual([50, 50, 250, 250]);
  });

  it("keeps an end on its box", () => {
    // WHEN
    const slid = slide(points, 0, { x: 500, y: 0 }, from, to);

    // THEN
    expect(slid[0]).toEqual({ x: 94, y: 40 });
    expect(isOnEdge(from, slid[0])).toBe(true);
  });

  it("does not take a part into a box", () => {
    // WHEN
    const slid = slide(points, 1, { x: 0, y: -100 }, from, to);

    // THEN
    expect(slid).toEqual(points);
  });
});

describe("tidy", () => {
  it("does not leave a part that leans", () => {
    // GIVEN: two boxes that are almost above each other
    const points = [
      { x: 10.4, y: 0 },
      { x: 10.4, y: 20 },
      { x: 10.6, y: 20 },
      { x: 10.6, y: 50 },
    ];

    // WHEN
    const tidied = tidy(points);

    // THEN
    expect(tidied).toEqual([
      { x: 10.4, y: 0 },
      { x: 10.4, y: 50 },
    ]);
  });

  it("leaves out the points where the line does not turn", () => {
    // GIVEN
    const points = [
      { x: 0, y: 0 },
      { x: 0, y: 10 },
      { x: 0, y: 10 },
      { x: 0, y: 20 },
      { x: 30, y: 20 },
    ];

    // WHEN
    const tidied = tidy(points);

    // THEN
    expect(tidied).toEqual([
      { x: 0, y: 0 },
      { x: 0, y: 20 },
      { x: 30, y: 20 },
    ]);
  });
});

const bent = [
  { x: 0, y: 0 },
  { x: 0, y: 10 },
  { x: 30, y: 10 },
];

describe("pointAt", () => {
  it.each([
    [0, { x: 0, y: 0 }],
    [0.5, { x: 10, y: 10 }],
    [1, { x: 30, y: 10 }],
  ])("measures the share of %d along the line", (share, expected) => {
    // WHEN
    const point = pointAt(bent, share);

    // THEN
    expect(point).toEqual(expected);
  });
});

describe("shareAt", () => {
  it.each([
    [{ x: -5, y: 4 }, 0.1],
    [{ x: 10, y: 25 }, 0.5],
    [{ x: 90, y: 10 }, 1],
  ])("is the place on the line that is closest to %o", (point, expected) => {
    // WHEN
    const share = shareAt(bent, point);

    // THEN
    expect(share).toBeCloseTo(expected);
  });
});
