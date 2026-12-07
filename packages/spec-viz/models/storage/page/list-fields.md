---
from:
  - 011_storage/002_page/tablespace_page.md#extent と空きの管理
---

```yaml
band:
  unit: byte
  perRow: 16
  edges: true
  rows:
    - name: アドレス
      cells:
        - { name: ページ番号, size: 4 }
        - { name: ページ内のオフセット, size: 2 }
    - name: base node
      cells:
        - { name: 長さ, size: 4 }
        - { name: 先頭のアドレス, size: 6 }
        - { name: 末尾のアドレス, size: 6 }
    - name: node
      cells:
        - { name: 前のアドレス, size: 6 }
        - { name: 次のアドレス, size: 6 }
```
