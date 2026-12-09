---
from:
  - errors/errors.md#ヒストグラム
drawing: tree
---

```mermaid
flowchart TD
    f1690["1690: `%s value is out of range in '%s'`"] -- "1 つ目の `%s`" --> buckets[" `Number of buckets`"]
    f1690 -- "2 つ目の `%s`" --> statement[" `ANALYZE TABLE`"]
    f1690 -- "例" --> ex1690[" `Number of buckets value is out of range in 'ANALYZE TABLE'`"]
    f3624["3624〜3627 の書式"] -- "1 つ目の `%s`" --> column["カラム名"]
    f3624 -- "2 つ目の `%s`" --> schema["スキーマ名"]
    f3624 -- "3 つ目の `%s`" --> table["テーブル名"]
```
