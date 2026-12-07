---
from:
  - 011_storage/007_lock/lock.md#ステートメントごとに取るロック
---

```yaml
joins:
  from: 011_storage/007_lock/lock.md#ステートメントごとに取るロック
  to: storage/lock/locking-read.md
  items:
    "`SELECT ... FOR SHARE`": [I, NK, REC]
    "`SELECT ... FOR UPDATE`": [I, NK, REC]
    "`UPDATE` / `DELETE` の探索": [I, NK, REC]
```
