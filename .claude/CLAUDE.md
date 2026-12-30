## Project

MineSQL is a relational database written in Go from scratch, modeled on MySQL (InnoDB), to understand how an RDB works inside. It is for learning and research, not for production use.

- `server` is a reference implementation that does not match the specification and will be removed. `vp run test` and `vp run lint` at the root, and CI through them, leave it out. When the implementation of the server starts, add `--filter ./server` to `packages` in `vite.config.ts` again, so that both run for it.
- `__legacy/` is kept out of git and holds code that is no longer maintained, such as the spec-viz experiment. Do not read it or base new work on it.
- Files of one session (task documents, one-off output, scratch code) go in `.claude/<session-id>/<name>/`, which is not committed. Use it instead of `/tmp`. For tasks with design decisions, follow skill: task-workflow.

## MySQL source

The MySQL source is a local checkout of mysql-server 8.4.7 (commit `aa461240270d809bcac336483b886b3d1789d4d9`), which the permalinks in `spec/docs/` point at. Its location differs by machine; with ghq it is `$(ghq root)/github.com/ren-yamanashi/mysql-server`, and InnoDB is under `storage/innobase/`. Before reading it, confirm that the checkout is at that commit (`git rev-parse HEAD`), and if it is not, check out the tag `mysql-8.4.7`. If a local MySQL server is available, you may connect to it to check costs or get an optimizer trace (on the maintainer's machine: `mysql -u root -proot -h 127.0.0.1 -P3311`, MySQL 8.0.39).

Read the source with Read / grep before writing how MySQL or InnoDB does something, since a design decision is only as sound as the comparison behind it. If you could not check, say it is a guess and do not cite line numbers or function names.

## Discussion

- Do not agree with the user too easily. If your grounds still stand after push-back, say so plainly with the reason. "Reconsider" is not "revert": revert only after you can name the premise that was wrong (e.g. "I missed line X of the document").
- Do not make design decisions on your own, in code or in documents. Present options and let the user decide. Do not revive a rejected direction in other words; if its premise changed, say so and ask again.
- Before writing code, tell the user what you will do and why. If something cannot be done or is pointless, say so before implementing it.
- Record any concern deferred to later work in a place that is read later (the task's `discussion.md`, a plan, an ADR). A completion report alone is not enough, because it is rarely read after the work ends.

## Review

Verify in detail by default. Back each claim of a report with the actual code, including claims of the form "checked the others and found none". Read the whole function, not a grep excerpt, before judging its behavior, since side effects and lock releases often sit at the end. Look at both the implementation and the tests.

## Code

- Do only the requested work with the smallest change. Do not mix in cleanup, refactoring, file merges, or design changes. When proposing, separate the minimal change from optional improvements.
- Confirm with the user before adding a type, struct, or file, or changing a public interface.
- Do not delete existing comments, tests, constructors, or public functions without permission.
- When moving a package, start from `git show` of the original, change only what the move needs, and check the result with `diff`.
- Do not add a wrapper struct, constructor, or file only to reduce parameters. Do not keep a parameter struct as a field; expand it in the constructor.
- Keep production code free of test-only code: no test-only fields, methods, error values, or interfaces, and test helpers only in `*_test.go`.
- Godoc holds only what the caller needs (what it does, arguments, return values, preconditions). Design, specification, and reasons go to design documents or ADRs.
- Do not write planning context in `.go` files (phase or group numbers, plan paths, "temporary", "TODO: later"), because it becomes false once the plan changes.
- Do not bulk-replace in test files with sed/perl/python; use a helper and fix each call by hand.
- Each implementation file has one test file (`xxx.go` ↔ `xxx_test.go`). Do not add standalone integration test files. Test files may exceed 250 lines to keep this one-to-one rule; implementation files keep the 250-line limit.
- When implementing, add or update the tests and the related design documents.

## Commands

```sh
vp run test                 # tests of spec-model and spec-visualize (at the root)
vp run lint                 # golangci-lint (at the root)
vp run check                # format check and the checks of spec-model and spec-visualize (at the root)
vp run check:review         # fails when the files of a review changed after its last record (at the root)
vp run test:v -run TestXxx  # one test, verbose (in server)
vp run test:cov             # coverage with an HTML report (in server)
```

Commit messages carry no AI signature trailer such as `Co-Authored-By`.
