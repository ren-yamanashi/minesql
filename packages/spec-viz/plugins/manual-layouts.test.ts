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
  it("手で直した配置がモデルのビューと合えば例外を投げない", async () => {
    // GIVEN: input(string)
    const dir: string = await workspace(dsl(elements, relations), dsl(elements, relations));

    // WHEN
    // THEN
    await expect(assertLayoutsMatch(dir)).resolves.toBeUndefined();
  });

  it("ビューに要素と関係が足されたら、足された要素と関係を並べて例外を投げる", async () => {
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

  it("ビューから関係が消されたら、消された関係を並べて例外を投げる", async () => {
    // GIVEN: input(string)
    const dir: string = await workspace(dsl(elements, relations), dsl(elements, ""));

    // WHEN
    // THEN
    await expect(assertLayoutsMatch(dir)).rejects.toThrow("removed: relation a -> b '読む'");
  });

  it("同じ 2 要素の間の関係が配置と同じ並びなら例外を投げない", async () => {
    // GIVEN: input(string)
    const dir: string = await workspace(
      dsl(elements, twoRelations, eachRelation),
      dsl(elements, twoRelations, eachRelation),
    );

    // WHEN
    // THEN
    await expect(assertLayoutsMatch(dir)).resolves.toBeUndefined();
  });

  it("同じ 2 要素の間の関係の並びが配置と入れ替わったら、その組と両方の並びを示して例外を投げる", async () => {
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

  it("どのビューの id とも合わない配置があれば例外を投げる", async () => {
    // GIVEN: input(string)
    const dir: string = await workspace(dsl(elements, relations), dsl(elements, relations), "old.likec4.snap");

    // WHEN
    // THEN
    await expect(assertLayoutsMatch(dir)).rejects.toThrow("layouts/old.likec4.snap: no view has this id");
  });

  it("全体像のほかのビューの配置も、モデルとのずれを並べて例外を投げる", async () => {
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
