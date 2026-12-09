import { describe, expect, it } from "vite-plus/test";
import { along, arrowHead, labelWidth, participantX, timeMargins, timeScale } from "./timeline-layout.ts";

describe("timeScale", () => {
  it("takes the scale the closest labels of any column need to stay apart, in any order", () => {
    // GIVEN
    const columns = [
      [
        { time: 1, height: 20 },
        { time: 0.5, height: 20 },
      ],
      [
        { time: 0.5, height: 40 },
        { time: 0.75, height: 20 },
        { time: 2, height: 40 },
      ],
    ];

    // WHEN
    const result = timeScale(columns, 10, 50);

    // THEN
    expect(result).toBe(160);
  });

  it("keeps the least scale when the labels are far apart or alone", () => {
    // WHEN
    const result = timeScale(
      [
        [{ time: 0, height: 10 }],
        [],
        [
          { time: 0, height: 10 },
          { time: 5, height: 10 },
        ],
      ],
      4,
      60,
    );

    // THEN
    expect(result).toBe(60);
  });
});

describe("timeMargins", () => {
  it("makes room above and below for the labels that would stick out, and at least the least room", () => {
    // GIVEN
    const columns = [
      [{ time: 0, height: 40 }],
      [
        { time: 4, height: 100 },
        { time: 2, height: 10 },
      ],
    ];

    // WHEN
    const result = timeMargins(columns, 20, 4, 8);

    // THEN
    expect(result).toEqual({ top: 28, bottom: 58 });
  });
});

describe("participantX", () => {
  it("puts each participant at the middle of its share of the column", () => {
    // WHEN
    const result = [0, 1].map((index) => participantX(index, 2, 400));

    // THEN
    expect(result).toEqual([100, 300]);
  });
});

describe("along and arrowHead", () => {
  it("finds the point a share of the way along a line", () => {
    // WHEN
    const result = along({ x: 0, y: 0 }, { x: 100, y: 40 }, 0.25);

    // THEN
    expect(result).toEqual({ x: 25, y: 10 });
  });

  it("points the head at the receiver from its tip, also at the start of the way", () => {
    // WHEN
    const result = arrowHead({ x: 0, y: 0 }, { x: 10, y: 0 }, { x: 0, y: 0 }, 8, 6);

    // THEN
    expect(result).toBe("0,0 -8,3 -8,-3");
  });
});

describe("labelWidth", () => {
  const room = { clear: 15, least: 100, edge: 4 };

  it("keeps a label between its lines, clear of them, where that leaves the least width", () => {
    // WHEN
    const result = labelWidth(100, 300, 400, room);

    // THEN
    expect(result).toBe(170);
  });

  it("lets a label take the column's width but its edges where the lines are too close, less when off center", () => {
    // WHEN
    const result = [labelWidth(40, 120, 160, room), labelWidth(20, 60, 160, room)];

    // THEN
    expect(result).toEqual([152, 72]);
  });
});
