---
from:
  - 011_storage/002_page/tablespace_page.md#ページ
---

```yaml
band:
  unit: byte
  perRow: 38
  edges: true
  rows:
    - name: ページ (16 KB)
      cells:
        - { name: ヘッダー, size: 38 }
        - { name: 本体, size: 16338 }
        - { name: トレーラー, size: 8 }
  brackets:
    - { row: ページ (16 KB), at: [4, 26], label: "CRC-32C (4〜25 バイト目)" }
    - { from: 本体, label: "CRC-32C (38 バイト目〜末尾の 8 バイトの手前)" }
```
