---
from:
  - 011_storage/005_redo/redo_log.md#redo ログレコード
---

```yaml
band:
  unit: byte
  rows:
    - table: 011_storage/005_redo/redo_log.md#1
  above:
    - 先頭は型 (1 バイト)
    - トランザクション ID は先頭に持たない
    - 先頭の欄は次のとおり
```
