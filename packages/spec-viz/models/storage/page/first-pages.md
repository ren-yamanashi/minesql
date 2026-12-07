---
from:
  - 011_storage/002_page/tablespace_page.md#テーブルスペース
---

```yaml
links:
  left:
    title: MySQL
    items:
      - { name: page 0, detail: FSP ヘッダーと extent 記述子 }
      - { name: page 1, detail: 変更バッファのビットマップ }
      - { name: page 2, detail: 最初の inode ページ }
      - { name: page 16384, detail: 記述子ページ }
      - { name: page 16385, detail: 変更バッファのビットマップ }
  right:
    title: MineSQL
    items:
      - { name: page 0, detail: FSP ヘッダーと extent 記述子 }
      - { name: page 1, detail: 最初の inode ページ }
      - { name: page 16384, detail: 記述子ページ }
  lines:
    - { left: page 0, right: page 0 }
    - { left: page 2, right: page 1 }
    - { left: page 16384, right: page 16384 }
```
