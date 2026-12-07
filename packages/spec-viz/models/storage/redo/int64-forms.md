---
from:
  - 011_storage/005_redo/redo_log.md#redo ログレコード
---

```yaml
band:
  unit: byte
  rows:
    - name: 上位を可変長
      result: 5〜9 バイト
      cells:
        - { name: 上位 32 ビット, size: 可変長, kind: varint, text: 可変長の整数 }
        - { name: 下位 32 ビット, size: 4 }
    - name: 0xFF で区切る (上位 32 ビットが 0)
      result: 1〜5 バイト
      cells:
        - { name: 下位 32 ビット, size: 可変長, kind: varint, text: 可変長の整数 }
    - name: 0xFF で区切る (上位 32 ビットが 0 でない)
      cells:
        - { name: "0xFF", size: 1 }
        - { name: 上位, size: 可変長, kind: varint, text: 可変長の整数 }
        - { name: 下位, size: 可変長, kind: varint, text: 可変長の整数 }
  kinds:
    varint:
      name: 可変長の整数 (32 ビット)
```
