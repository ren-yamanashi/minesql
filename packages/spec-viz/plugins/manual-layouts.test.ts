import { mkdirSync, mkdtempSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { LikeC4 } from "likec4";
import { describe, expect, it } from "vite-plus/test";
import { assertLayoutsMatch } from "./manual-layouts.ts";

const dsl = (elements: string, relations: string, view = "") => `specification {
  element box
}
model {
${elements}
${relations}
}
views {
  view index {
    include *
${view}
  }
}
`;
const elements = "  a = box 'A'\n  b = box 'B'";
const relations = "  a -> b '読む'";
const twoRelations = "  a -> b '読む'\n  a -> b '書く'";
const eachRelation = "    include a -> b with { multiple true }";

/** A workspace with the model and, as the manual layout of its view, the view LikeC4 lays out from `laidOut`. */
async function workspace(laidOut: string, model: string, file = "index.likec4.snap"): Promise<string> {
  const dir = mkdtempSync(join(tmpdir(), "layouts-"));
  writeFileSync(join(dir, "model.c4"), laidOut);
  const likec4 = await LikeC4.fromWorkspace(dir, { logger: false });
  const view = (await likec4.layoutedModel()).view("index").$view;
  likec4.dispose();
  mkdirSync(join(dir, ".likec4"));
  writeFileSync(join(dir, ".likec4", file), JSON.stringify(view));
  writeFileSync(join(dir, "model.c4"), model);
  return dir;
}

describe("assertLayoutsMatch", () => {
  it("does not throw when the hand-made layouts match the views of the model", async () => {
    // GIVEN: input(string)
    const dir: string = await workspace(dsl(elements, relations), dsl(elements, relations));

    // WHEN
    // THEN
    await expect(assertLayoutsMatch(dir)).resolves.toBeUndefined();
  });

  it("throws listing the added elements and relations when a view gains elements and relations", async () => {
    // GIVEN: input(string)
    const dir: string = await workspace(
      dsl(elements, relations),
      dsl(`${elements}\n  c = box 'C'`, `${relations}\n  b -> c '書く'`),
    );

    // WHEN
    // THEN
    await expect(assertLayoutsMatch(dir)).rejects.toThrow(
      /layouts\/index\.likec4\.snap:\n {2}added: element c 'C'\n {2}added: relation b -> c '書く'/,
    );
  });

  it("throws listing the removed relations when a view loses relations", async () => {
    // GIVEN: input(string)
    const dir: string = await workspace(dsl(elements, relations), dsl(elements, ""));

    // WHEN
    // THEN
    await expect(assertLayoutsMatch(dir)).rejects.toThrow("removed: relation a -> b '読む'");
  });

  it("does not throw when the relations between the same two elements are in the order of the layout", async () => {
    // GIVEN: input(string)
    const dir: string = await workspace(
      dsl(elements, twoRelations, eachRelation),
      dsl(elements, twoRelations, eachRelation),
    );

    // WHEN
    // THEN
    await expect(assertLayoutsMatch(dir)).resolves.toBeUndefined();
  });

  it("throws showing the pair and both orders when the relations between the same two elements are in a different order from the layout", async () => {
    // GIVEN: input(string)
    const dir: string = await workspace(
      dsl(elements, twoRelations, eachRelation),
      dsl(elements, "  a -> b '書く'\n  a -> b '読む'", eachRelation),
    );

    // WHEN
    // THEN
    await expect(assertLayoutsMatch(dir)).rejects.toThrow(
      "layouts/index.likec4.snap:\n  order-changed: relations a -> b: the layout has '読む', '書く', the model has '書く', '読む'",
    );
  });

  it("throws when a layout matches the id of no view", async () => {
    // GIVEN: input(string)
    const dir: string = await workspace(dsl(elements, relations), dsl(elements, relations), "old.likec4.snap");

    // WHEN
    // THEN
    await expect(assertLayoutsMatch(dir)).rejects.toThrow("layouts/old.likec4.snap: no view has this id");
  });

  it("throws listing the drifts from the model for the layouts of views other than the overview too", async () => {
    // GIVEN: input(string)
    const withModuleView = (model: string) => model.replace("views {", "views {\n  view m {\n    include *\n  }");
    const dir = mkdtempSync(join(tmpdir(), "layouts-"));
    writeFileSync(join(dir, "model.c4"), withModuleView(dsl(elements, relations)));
    const likec4 = await LikeC4.fromWorkspace(dir, { logger: false });
    const laidOut = (await likec4.layoutedModel()).view("m").$view;
    likec4.dispose();
    mkdirSync(join(dir, ".likec4"));
    writeFileSync(join(dir, ".likec4", "m.likec4.snap"), JSON.stringify(laidOut));
    writeFileSync(join(dir, "model.c4"), withModuleView(dsl(`${elements}\n  c = box 'C'`, relations)));

    // WHEN
    // THEN
    await expect(assertLayoutsMatch(dir)).rejects.toThrow(/layouts\/m\.likec4\.snap:\n {2}added: element c 'C'/);
  });
});
