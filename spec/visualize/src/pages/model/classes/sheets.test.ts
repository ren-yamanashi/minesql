import { describe, expect, it } from "vite-plus/test";
import { type Box, fit } from "../../../map/view";
import { BTREE, inModule } from "../../../model/model";
import { childrenOf } from "./graph";
import { draw, isOpen, layOut, limitsIn, type Sheet, sheetAt } from "./sheets";
import { classModels, graphAt } from "./whole";

const sheets = layOut(await draw(graphAt, {}));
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
    const opening = Object.entries(classModels).flatMap(([module, model]) =>
      Object.keys(model.elements)
        .filter((id) => childrenOf(model, id).length > 0)
        .map((id) => inModule(module, id)),
    );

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
  it("is the level that fills the window, though one in its middle is close enough to show", () => {
    // GIVEN
    const views = sheets.map((sheet) => ({ sheet, view: fit(sheet.world, port) }));
    const showing = views.filter(({ sheet, view }) =>
      sheets.some((inner) => inner.path.at(-2) === sheet.id && inner.id !== undefined && isOpen(inner, view, port)),
    );

    // WHEN
    const astray = views.filter(({ sheet, view }) => sheetAt(sheets, view, port) !== sheet);

    // THEN
    expect(showing).not.toEqual([]);
    expect(astray).toEqual([]);
  });

  it("is a level in the middle of the window once it is half as large as the window", () => {
    // GIVEN: a level that shows in its box before it is half as large as the window
    const inner = sheetOf(inModule("011_storage/003_buffer", "buffer.lruList"));
    const { x, y, scale } = fit(inner.world, port);
    const views = [0.45, 0.55].map((share) => ({ x, y, scale: scale * share }));

    // WHEN
    const [far, near] = views.map((view) => sheetAt(sheets, view, port));

    // THEN
    expect(views.map((view) => isOpen(inner, view, port))).toEqual([true, true]);
    expect(far.id).toBe(inner.path.at(-2));
    expect(near).toBe(inner);
  });
});

describe("limitsIn", () => {
  it("lets the reader come close to the innermost level in the middle, and see the whole", () => {
    // GIVEN
    const inner = sheetOf(inModule(BTREE, "btree.node.pageDirectory"));
    const view = fit(inner.world, port);

    // WHEN
    const [least, most] = limitsIn(sheets, view, port);

    // THEN
    expect(least).toBeLessThan(fit(sheetOf(undefined).world, port).scale);
    expect(most * inner.scale).toBeCloseTo(4);
  });
});
