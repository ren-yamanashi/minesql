import { execFileSync } from "node:child_process";
import { existsSync, mkdtempSync, rmSync, symlinkSync, unlinkSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";

const git = (cwd: string, args: string[]) =>
  execFileSync("git", args, { cwd, encoding: "utf8", stdio: ["ignore", "pipe", "pipe"] }).trim();

/** The root of the repository `dir` is in, and the commit its HEAD left `main` at (`git merge-base HEAD main`). */
export function mergeBase(dir: string): { root: string; commit: string } {
  return { root: git(dir, ["rev-parse", "--show-toplevel"]), commit: git(dir, ["merge-base", "HEAD", "main"]) };
}

/**
 * Checks `commit` of the repository at `root` out into a new worktree in a directory of its own under the OS's
 * temporary directory, links into it each of `links` that `root` has (paths under the root, such as the installed
 * packages), runs `work` on the worktree's root, and removes the worktree and its directory whether `work` ends or
 * throws. The links are removed first, so that removing the worktree does not reach what they point to.
 */
export async function inWorktree<T>(
  root: string,
  commit: string,
  links: string[],
  work: (tree: string) => Promise<T>,
): Promise<T> {
  const dir = mkdtempSync(join(tmpdir(), "spec-viz-review-"));
  const tree = join(dir, "tree");
  const linked: string[] = [];
  try {
    git(root, ["worktree", "add", "--detach", "--quiet", tree, commit]);
    for (const link of links.filter((path) => existsSync(join(root, path)))) {
      symlinkSync(join(root, link), join(tree, link));
      linked.push(join(tree, link));
    }
    return await work(tree);
  } finally {
    for (const link of linked) unlinkSync(link);
    if (existsSync(tree)) git(root, ["worktree", "remove", "--force", tree]);
    rmSync(dir, { recursive: true, force: true });
  }
}
