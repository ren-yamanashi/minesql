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
    - name: ページ (16 KB)
      cells:
        - { name: ヘッダー, size: 38 }
        - { name: 本体, size: 16338 }
        - { name: トレーラー, size: 8 }
  brackets:
    - { from: 本体, label: "CRC-32C (38 バイト目〜末尾の 8 バイトの手前)" }
  above: [チェックサムは既定で crc32, チェックサムは次の式で計算する, チェックサム = CRC-32C]
```
