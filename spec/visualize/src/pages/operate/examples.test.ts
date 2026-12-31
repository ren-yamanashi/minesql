import { describe, expect, it } from "vite-plus/test";
import { examples } from "./examples";
import { run } from "./simulate/run";
import { findNode } from "./tree";

const stepsOf = (title: string): string[] => {
  const example = examples.find((one) => one.title === title);
  if (example === undefined) throw new Error(`no example: ${title}`);
  return run(example.tree, example.operation).flatMap(({ path }) => path.map(({ step }) => step));
};

describe("examples", () => {
  it.each([
    ["65 をノードの途中に挿入して分割", "split"],
    ["90 を末尾に挿入して分割", "split"],
    ["80 を末尾に挿入して、空きがあっても早めに分割", "split"],
    ["85 を挿入してルートノードまで分割", "raise"],
    ["2 マスの 25 を、ノードを詰め直して挿入", "reorganize"],
    ["60 を大きくする更新で分割", "split"],
    ["50 を小さくする更新でマージ", "merge-left"],
    ["逆順の走査 (小さい方へ) の途中で、別の操作が 60 を消す", "search-again"],
    ["逆順の走査 (小さい方へ) で、左のリーフノードのラッチを取る前に、そのノードが分割される", "search-again"],
    ["15 から 155 の行数を、途中から見積もる", "switch-to-estimate"],
    ["パージで左の兄弟ノードへマージ", "merge-left"],
    ["パージでツリーが低くなる", "shrink-root"],
    ["110 の挿入をロールバックして、空になったノードを解放", "free-node"],
  ])("shows what its title says: %s", (title, step) => {
    // GIVEN / WHEN / THEN
    expect(stepsOf(title)).toContain(step);
  });

  it("puts the record into the right sibling without a split", () => {
    // GIVEN / WHEN
    const steps = stepsOf("85 を右の兄弟ノードに挿入して分割を避ける");

    // THEN
    expect(steps).toContain("is-root");
    expect(steps).not.toContain("split");
  });

  it("takes the latch of the leaf and then leaves the record that an insert used again", () => {
    // GIVEN / WHEN
    const steps = stepsOf("パージが、挿入でもう一度使われた 60 を消さない");

    // THEN
    expect(steps).toContain("leaf-latch");
    expect(steps).not.toContain("optimistic");
    expect(steps).not.toContain("remove");
  });

  it("starts from trees whose root is a branch node", () => {
    // GIVEN / WHEN / THEN
    for (const { tree } of examples) expect(findNode(tree, tree.root).level).toBeGreaterThan(0);
  });
});
