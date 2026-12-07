---
from:
  - 010_executor/executor.md#ロック読み取り
---

```yaml
links:
  left:
    title: ステートメント
    items:
      - "`FOR SHARE`"
      - "`FOR UPDATE`"
      - UPDATE / DELETE
      - それ以外の SELECT
  right:
    title: 読み取りの種類
    items:
      - 共有の行ロックを取る読み取り
      - 排他の行ロックを取る読み取り
      - ロックを取らない読み取り (Consistent Read)
  lines:
    - { left: "`FOR SHARE`", right: 共有の行ロックを取る読み取り }
    - { left: "`FOR UPDATE`", right: 排他の行ロックを取る読み取り }
    - { left: UPDATE / DELETE, right: 排他の行ロックを取る読み取り }
    - { left: それ以外の SELECT, right: ロックを取らない読み取り (Consistent Read) }
```
