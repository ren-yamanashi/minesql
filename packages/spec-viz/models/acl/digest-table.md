---
from:
  - 007_acl/acl.md#認証文字列
---

```yaml
band:
  unit: char
  perRow: 16
  rows:
    - name: 文字の表
      cells:
        - { name: 0〜15 番目, size: 16 }
        - { name: 16〜31 番目, size: 16 }
        - { name: 32〜47 番目, size: 16 }
        - { name: 48〜63 番目, size: 16 }
  examples:
    - values:
        - cells: [0〜15 番目, 48〜63 番目]
          item: 文字の表は
```
