import { execFileSync } from "node:child_process";
import { existsSync, mkdirSync, mkdtempSync, readFileSync, realpathSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, describe, expect, it } from "vite-plus/test";
import { inWorktree, mergeBase } from "./merge-base.ts";

// The settings of the machine running the tests (hooks, signing) are left out of the commits of the repository made here.
const git = (cwd: string, args: string[]) =>
  execFileSync(
    "git",
    ["-c", "user.name=test", "-c", "user.email=test@example.com", "-c", "core.hooksPath=/dev/null", ...args],
    { cwd, encoding: "utf8", stdio: ["ignore", "pipe", "pipe"], env: { ...process.env, GIT_CONFIG_NOSYSTEM: "1" } },
  ).trim();

const made: string[] = [];
afterEach(() => {
  for (const dir of made.splice(0)) rmSync(dir, { recursive: true, force: true });
});

/** A repository whose branch `topic` changes `words.txt` after `main`, with the untracked directory `deps`. */
function repository(): { root: string; base: string } {
  const root = realpathSync(mkdtempSync(join(tmpdir(), "merge-base-test-")));
  made.push(root);
  git(root, ["init", "--quiet", "-b", "main"]);
  writeFileSync(join(root, "words.txt"), "before\n");
  git(root, ["add", "words.txt"]);
  git(root, ["commit", "--quiet", "--no-gpg-sign", "-m", "base"]);
  const base = git(root, ["rev-parse", "HEAD"]);
  git(root, ["switch", "--quiet", "-c", "topic"]);
  writeFileSync(join(root, "words.txt"), "after\n");
  git(root, ["commit", "--quiet", "--no-gpg-sign", "-am", "topic"]);
  mkdirSync(join(root, "deps"));
  writeFileSync(join(root, "deps", "kept.txt"), "kept\n");
  return { root, base };
}

describe("mergeBase", () => {
  it("finds the root of the repository and the commit the branch left main at", () => {
    // GIVEN
    const { root, base } = repository();

    // WHEN
    const result = mergeBase(join(root, "deps"));

    // THEN
    expect(result).toEqual({ root, commit: base });
  });
});

describe("inWorktree", () => {
  it("runs the work on the commit with the links, then removes the worktree but not what the links point to", async () => {
    // GIVEN
    const { root, base } = repository();

    // WHEN
    const seen = await inWorktree(root, base, ["deps", "not-there"], async (tree) => ({
      tree,
      words: readFileSync(join(tree, "words.txt"), "utf8"),
      linked: readFileSync(join(tree, "deps", "kept.txt"), "utf8"),
    }));

    // THEN
    expect({
      words: seen.words,
      linked: seen.linked,
      treeLeft: existsSync(seen.tree),
      worktrees: git(root, ["worktree", "list"]).split("\n").length,
      depsLeft: readFileSync(join(root, "deps", "kept.txt"), "utf8"),
      branchWords: readFileSync(join(root, "words.txt"), "utf8"),
    }).toEqual({
      words: "before\n",
      linked: "kept\n",
      treeLeft: false,
      worktrees: 1,
      depsLeft: "kept\n",
      branchWords: "after\n",
    });
  });

  it("removes the worktree when the work throws, and throws on", async () => {
    // GIVEN
    const { root, base } = repository();
    let tree = "";

    // WHEN
    const result = inWorktree(root, base, ["deps"], async (checkedOut) => {
      tree = checkedOut;
      throw new Error("the work failed");
    });

    // THEN
    await expect(result).rejects.toThrow("the work failed");
    expect({ treeLeft: existsSync(tree), worktrees: git(root, ["worktree", "list"]).split("\n").length }).toEqual({
      treeLeft: false,
      worktrees: 1,
    });
  });
});
