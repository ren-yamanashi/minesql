---
from:
  - 011_storage/006_undo/undo_log.md#Read View
---

| 分離レベル      | Read View を作る時点                   | 作った Read View                                              |
| --------------- | -------------------------------------- | ------------------------------------------------------------- |
| REPEATABLE READ | 最初の Consistent Read                 | 以後の Consistent Read も、同じ Read View を使う              |
| READ COMMITTED  | ステートメントの最初の Consistent Read | `BEGIN` の中では、ステートメントの終わりに Read View を閉じる |
