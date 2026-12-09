---
from:
  - 011_storage/003_buffer/buffer_pool.md#ダンプと復元
---

```yaml
band:
  unit: char
  rows:
    - name: 1 行 (1 ページ)
      cells:
        - { name: テーブルスペース ID, size: 10, text: 10 進 }
        - { name: カンマ }
        - { name: ページ番号, size: 2, text: 10 進 }
  examples:
    - values:
        - cells: [テーブルスペース ID, ページ番号]
          item: 1 行に 1 ページで
  above:
    - 1 行に 1 ページで
```
