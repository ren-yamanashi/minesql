---
from:
  - 006_dictionary/data_dictionary.md#ディクショナリテーブル
---

```yaml
band:
  unit: item
  rows:
    - name: "`lower_value` と `upper_value`"
      result: 241 文字
      cells:
        - { name: "`base64:type254:` (15 文字)", kind: prefix }
        - { name: 1 行目 (76 文字), kind: base64 }
        - { name: 1 行目の後 (1 文字), kind: newline, text: "0x0A" }
        - { name: 2 行目 (76 文字), kind: base64 }
        - { name: 2 行目の後 (1 文字), kind: newline, text: "0x0A" }
        - { name: 3 行目 (72 文字), kind: base64 }
  kinds:
    prefix:
      name: 接頭辞
    base64:
      name: base64
    newline:
      name: 改行
  brackets:
    - from: 1 行目 (76 文字)
      to: 3 行目 (72 文字)
      label: utf8mb4 の 42 文字 (最大 168 バイト) を base64 で符号化した 224 文字
  above:
    - "`lower_value` と `upper_value` の 241 は"
```
