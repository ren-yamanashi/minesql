---
name: test-add
description: Use when writing or changing Go tests in this project, or when asked to create the test file for a Go file. Gives the project's test conventions (one test function per method, t.Run with Japanese names, GIVEN/WHEN/THEN, one test file per implementation file) and the steps to write, run, and check coverage.
argument-hint: [filepath]
---

Create the test file for the specified Go file.

Target file: $ARGUMENTS (if empty, the Go file whose tests you are writing)

## Steps

### 1. Read the files

- Read the implementation file (`*.go`) specified by the argument
- If the types and functions used in the implementation file are defined in other files, also read them as needed (to the extent necessary to write the tests accurately)
- If an existing test file (`*_test.go`) is in the same directory, read it to align the way the tests are written

### 2. Write the tests

Write tests for each public function / method of the target file.

#### Test structure

- Name the test function `Test${MethodName}` (e.g. `TestAccess`, `TestEvict`). If the name collides within the package, use `Test${StructName}${MethodName}` (e.g. `TestPageToBytes`). If the name of an existing test function does not follow this rule, fix it
- Create one test function per target public function / method. Do not make scenario tests, boundary-value tests, and special scenarios (rollback on error, concurrent access, retry, automatic flush failure, etc.) independent functions such as `TestXxxRollback`; add them with `t.Run` inside the test function of the target function
- Make the order of the test functions match the order of definition of the methods / functions in the target `.go` file. If the order is wrong in an existing test file, fix it
- Always use `t.Run`, even when there is only one test case
- Write the subtest names of `t.Run` in Japanese
- Put a space between full-width and half-width characters (e.g. `"8 バイトのデータから Id を復元できる"`, meaning "can restore an Id from 8 bytes of data")
- Write the comments of each test case in GIVEN/WHEN/THEN format

#### File placement

- **Make the implementation file and the test file correspond one to one** (= `xxx.go` ↔ `xxx_test.go`). Create one test file for one implementation file, and collect the invariants of the target implementation file in that test file
- Even for the purpose of an integration test, if there is no corresponding implementation file, merge it into an existing `integration_xxx_test.go` or the like, and do not increase the number of new independent integration test files (= file names that contain internal-plan context, or temporary end-to-end test files that do not correspond to a single implementation file)
- If a scenario verifies "the invariants of the corresponding implementation file", place it in the one-to-one `*_test.go` (e.g. a scenario that checks an invariant of the struct defined in `foo.go` goes in `foo_test.go`, even if it also calls other files)
- **Do not split a test file even if it exceeds 250 lines**. The 250-line constraint of the global settings does not apply to test files, and the one-to-one principle is maintained

#### Coverage of test cases

Write test cases from the following perspectives:

- Normal cases: confirm the basic behavior
- Abnormal cases: paths that return an error, invalid input
- Boundary values: empty, one element, exactly at capacity, etc.
- Branches: cases that cover each conditional branch in the implementation code

#### How to write the tests

- Use `github.com/stretchr/testify/assert` for assertions
- If a test helper is needed, define it at the very bottom of the same test file
- Write the test data as literals inside the test function (do not use external files)

### 3. Run the tests

Run the tests with `go test ./<package-path>/ -v` and confirm that all tests PASS.

### 4. Check the coverage

Check the statement coverage of the target file with `go test ./<package-path>/ -cover`, and aim for 80% or more. If it falls below 80%, identify the missing paths and add test cases.

### 5. Handling failures

If a test fails, investigate the cause, fix the test code, and run it again. If the cause seems to be a bug in the implementation code, report it to the user instead of fixing the test.
