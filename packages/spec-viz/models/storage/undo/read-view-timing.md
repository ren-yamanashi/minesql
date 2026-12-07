---
from:
  - 011_storage/006_undo/undo_log.md#Read View
---

| 分離レベル                                        | REPEATABLE READ                                  | READ COMMITTED                                                |
| ------------------------------------------------- | ------------------------------------------------ | ------------------------------------------------------------- |
| Read View を作る時点                              | 最初の Consistent Read                           | ステートメントの最初の Consistent Read                        |
| 作った Read View                                  | 以後の Consistent Read も、同じ Read View を使う | `BEGIN` の中では、ステートメントの終わりに Read View を閉じる |
| `START TRANSACTION WITH CONSISTENT SNAPSHOT` では | 開始と同時に Read View を作る                    | 作らない                                                      |
