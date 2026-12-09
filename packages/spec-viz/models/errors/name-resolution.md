---
from:
  - errors/errors.md#名前解決
drawing: tree
---

```mermaid
flowchart TD
    f1146["1146: `Table '%-.192s.%-.192s' doesn't exist`"] -- " `SELECT * FROM nosuch` (デフォルトスキーマ `db1`)" --> ex1146[" `Table 'db1.nosuch' doesn't exist`"]
    f1054["1054: `Unknown column '%-.192s' in '%-.192s'`"] -- " `SELECT nocol FROM t`" --> ex1054[" `Unknown column 'nocol' in 'field list'`"]
    f1052["1052: `Column '%-.192s' in %-.192s is ambiguous`"] -- " `SELECT id FROM t a, t b`" --> ex1052[" `Column 'id' in field list is ambiguous`"]
    f1051["1051: `Unknown table '%-.129s'`"] -- " `DROP TABLE nosuch` (デフォルトスキーマ `db1`)" --> ex1051[" `Unknown table 'db1.nosuch'`"]
```
