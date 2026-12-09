---
from:
  - 011_storage/002_page/tablespace_page.md#テーブルスペース
  - 011_storage/002_page/tablespace_page.md#MineSQL の設計の要点
---

```yaml
links:
  left:
    title: MySQL
    items:
      - { name: page 0, detail: FSP ヘッダーと extent 記述子 }
      - { name: page 1, detail: 変更バッファのビットマップ }
      - { name: page 2, detail: 最初の inode ページ }
      - { name: page 3〜4, detail: 変更バッファのヘッダーと B+Tree のルート }
      - { name: page 5, detail: トランザクションシステム }
      - { name: page 6, detail: 最初のロールバックセグメント }
      - { name: page 7, detail: ディクショナリヘッダー }
  right:
    title: MineSQL
    items:
      - { name: page 0, detail: FSP ヘッダーと extent 記述子 }
      - { name: page 1, detail: 最初の inode ページ }
      - { name: page 2, detail: トランザクションシステム }
      - { name: page 3, detail: ディクショナリヘッダー }
  lines:
    - { left: page 0, right: page 0 }
    - { left: page 2, right: page 1 }
    - { left: page 5, right: page 2 }
    - { left: page 7, right: page 3 }
```
