import { describe, expect, it } from "vite-plus/test";
import { type Box, fit } from "../../../map/view";
import { childrenOf, classModel } from "./graph";
import { draw, isOpen, layOut, limitsIn, type Sheet, sheetAt } from "./sheets";

const sheets = layOut(await draw(classModel, {}));
const port = { width: 1350, height: 820 };
const sheetOf = (id: string | undefined): Sheet => {
  const found = sheets.find((sheet) => sheet.id === id);
  if (found === undefined) throw new Error(`no sheet: ${id}`);
  return found;
};
const isIn = (inner: Box, outer: Box): boolean =>
  inner.x > outer.x - 0.01 &&
  inner.y > outer.y - 0.01 &&
  inner.x + inner.width < outer.x + outer.width + 0.01 &&
  inner.y + inner.height < outer.y + outer.height + 0.01;

describe("layOut", () => {
  it("has a diagram for the whole and for each element with something inside, in the box of the element", () => {
    // GIVEN
    const opening = Object.keys(classModel.elements).filter((id) => childrenOf(classModel, id).length > 0);

    // WHEN
    const ids = sheets.map(({ id }) => id);
    const outside = sheets.filter(({ world, around, path }) => {
      return !isIn(world, around) || !isIn(around, sheetOf(path.at(-2)).world);
    });

    // THEN
    expect(ids.map(String).sort()).toEqual([undefined, ...opening].map(String).sort());
    expect(outside).toEqual([]);
  });
});

describe("isOpen", () => {
  it("shows only the outermost level when the whole is in the window", () => {
    // GIVEN
    const view = fit(sheetOf(undefined).world, port);

    // WHEN
    const open = sheets.filter((sheet) => isOpen(sheet, view, port));

    // THEN
    expect(open.map(({ id }) => id)).toEqual([undefined]);
  });

  it.each([port, { width: 500, height: 300 }])(
    "opens a level that fills the window, however small it is: %o",
    (size) => {
      // GIVEN
      const inner = sheets.slice(1);

      // WHEN
      const closed = inner.filter((sheet) => !isOpen(sheet, fit(sheet.world, size), size));

      // THEN
      expect(closed).toEqual([]);
    },
  );
});

describe("sheetAt", () => {
  it("is the level that fills the window, unless one in it is open in the middle", () => {
    // GIVEN
    const views = sheets.map((sheet) => ({ sheet, view: fit(sheet.world, port) }));

    // WHEN
    const astray = views.filter(
      ({ sheet, view }) => !sheetAt(sheets, view, port).path.join().startsWith(sheet.path.join()),
    );

    // THEN
    expect(astray).toEqual([]);
  });
});

describe("limitsIn", () => {
  it("lets the reader come close to the innermost level in the middle, and see the whole", () => {
    // GIVEN
    const inner = sheetOf("btree.node.pageDirectory");
    const view = fit(inner.world, port);

    // WHEN
    const [least, most] = limitsIn(sheets, view, port);

    // THEN
    expect(least).toBeLessThan(fit(sheetOf(undefined).world, port).scale);
    expect(most * inner.scale).toBeCloseTo(4);
  });
});
