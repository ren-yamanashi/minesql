---
from:
  - 011_storage/002_page/tablespace_page.md#ページ
---

```yaml
band:
  unit: byte
  perRow: 26
  edges: true
  rows:
    - name: ヘッダー
      table: 011_storage/002_page/tablespace_page.md#6
  brackets:
    - { from: ページ番号, to: ページ型, label: "CRC-32C (4〜25 バイト目)" }
```
