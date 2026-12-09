---
from:
  - errors/errors.md#メッセージの書式
---

```yaml
links:
  left:
    title: 書式の指定
    items:
      - "`%s`"
      - "`%-.64s`"
      - "`%d`"
      - "`%u`"
      - "`%ld`"
      - "`%lu`"
  right:
    title: 埋め込む値
    items:
      - 文字列
      - 整数
  lines:
    - { left: "`%s`", right: 文字列 }
    - { left: "`%-.64s`", right: 文字列 }
    - { left: "`%d`", right: 整数 }
    - { left: "`%u`", right: 整数 }
    - { left: "`%ld`", right: 整数 }
    - { left: "`%lu`", right: 整数 }
```
