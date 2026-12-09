---
from:
  - errors/errors.md#書き込みの値と制約
drawing: tree
---

```mermaid
flowchart TD
    f1062["1062: `Duplicate entry '%-.64s' for key '%-.385s'`"] -- "1 つ目の `%s`" --> value["重複した値"]
    f1062 -- "2 つ目の `%s`" --> key["テーブル名.インデックス名 (主キーのインデックス名は `PRIMARY`)"]
    f1062 -- "例" --> ex1062[" `Duplicate entry '1' for key 't.PRIMARY'`"]
    f1406["1406: `Data too long for column '%s' at row %ld`"] -- " `%ld`" --> row1406["ステートメントの中で何行目の値か (1 から数える)"]
    f1406 -- "例" --> ex1406[" `Data too long for column 'name' at row 1`"]
    f1264["1264: `Out of range value for column '%s' at row %ld`"] -- " `%ld`" --> row1264["ステートメントの中で何行目の値か (1 から数える)"]
    f1366["1366: `Incorrect %-.32s value: '%-.128s' for column '%.192s' at row %ld`"] -- "1 つ目の `%s`" --> type["カラムの型の名前"]
    f1366 -- " `%ld`" --> row1366["ステートメントの中で何行目の値か (1 から数える)"]
    f1366 -- "例" --> ex1366[" `Incorrect integer value: 'x' for column 'u' at row 1`"]
    f1136["1136: `Column count doesn't match value count at row %ld`"] -- " `%ld`" --> row1136["ステートメントの中で何行目の値か (1 から数える)"]
    f1451["1451: `Cannot delete or update a parent row: a foreign key constraint fails%.192s`"] -- " `%s`" --> fk1451["空白の後に、子のテーブルと外部キーの定義"]
    f1452["1452: `Cannot add or update a child row: a foreign key constraint fails%.192s`"] -- " `%s`" --> fk1452["空白の後に、子のテーブルと外部キーの定義"]
```
