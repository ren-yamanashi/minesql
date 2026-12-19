---
description: Self-review the diff of the current branch and verify that there are no unintended changes
---

Self-review the diff of the current branch and verify that there are no unintended changes.

## Steps

### 1. Get the diff

Get the whole diff from the main branch with `git diff main...HEAD`. If there are uncommitted changes, also include `git diff HEAD`.

### 2. Detect deleted elements

Check whether the diff contains any of the following. If it does, judge whether the deletion was explicitly instructed by the user. If it was not instructed, point it out.

- Deletion or change of comments (godoc comments, inline comments, field comments)
- Deletion of test files
- Deletion of test cases (`t.Run`)
- Deletion of constructors (`New*` functions)
- Deletion of public methods and public functions

### 3. Verify moved files

Match the deleted files against the newly created files, and for those that can be judged to be package moves, verify the following:

- Get the content of the original file with `git show main:{original path}`
- Diff it against the moved file and check that there are no differences other than changes of the package name and type names
- Check that no comments or constructors have disappeared and that no comments have shifted position
- If there are differences, judge whether they are intentional changes (e.g. a change to an internal method call) or unintended losses

### 4. Detect unnecessary changes

Check whether there are changes unrelated to the current task:

- Changes of timeout values or setting values
- Formatting changes other than import order
- Renames of variables
- Changes to unrelated files

### 5. Check struct literals

Check whether there is any place that creates a struct that has a constructor (`New*`) directly with a struct literal (`Type{field: value}`). If a constructor exists, it should be used.

### 6. Report

Report the detected problems in the following format:

```
## Self-review result

### Unintended deletions
- (none / specific finding)

### Differences in moved files
- (none / specific finding)

### Unnecessary changes
- (none / specific finding)

### Constructors not used
- (none / specific finding)
```

If problems are found, also fix them. After fixing, verify again with `vp run lint && vp run test`.
