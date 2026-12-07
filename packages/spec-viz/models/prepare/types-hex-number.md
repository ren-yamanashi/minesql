---
from:
  - 008_prepare/type_rules.md#16 進数・2 進数のリテラルとイントロデューサー
---

```yaml
band:
  unit: char
  kinds:
    unsigned:
      name: バイト列を符号なしの整数として読む (先頭のバイトが上位)
    text:
      name: 文字列として、文字列を数値として読む規則で読む
  examples:
    - name: "`0x41 + 0`"
      rows:
        - name: 式
          cells:
            - { name: 接頭辞, size: 2, pale: true }
            - { name: 1 バイト目, size: 2, kind: unsigned }
            - { name: 式の残り, size: 4, pale: true }
      values:
        - cells: [接頭辞, 式の残り]
          item: "例: `0x41 + 0`"
          code: 1
      result: "65"
    - name: "`b'1000001'`"
      rows:
        - name: 式
          cells:
            - { name: 接頭辞, size: 2, pale: true }
            - { name: 1 バイトの下位 7 ビット, size: 7, kind: unsigned }
            - { name: 閉じの引用符, pale: true }
      values:
        - cells: [接頭辞, 閉じの引用符]
          item: 16 進数・2 進数のリテラル (
          code: 3
      result: "65"
    - name: "`X'0100' + 0`"
      rows:
        - name: 式
          cells:
            - { name: 接頭辞, size: 2, pale: true }
            - { name: 1 バイト目 (上位), size: 2, kind: unsigned }
            - { name: 2 バイト目 (下位), size: 2, kind: unsigned }
            - { name: 閉じの引用符, pale: true }
            - { name: 式の残り, size: 4, pale: true }
      values:
        - cells: [接頭辞, 式の残り]
          item: "例: `0x41 + 0`"
          code: 2
      result: "256"
    - name: "`'A' + 0`"
      rows:
        - name: 式
          cells:
            - { name: 開きの引用符, pale: true }
            - { name: 文字, kind: text }
            - { name: 閉じの引用符, pale: true }
            - { name: 式の残り, size: 4, pale: true }
      values:
        - cells: [開きの引用符, 式の残り]
          item: "例: `0x41 + 0`"
          code: 3
      result: "0"
    - name: "`X'3132' + 0`"
      rows:
        - name: 式
          cells:
            - { name: 接頭辞, size: 2, pale: true }
            - { name: 1 バイト目 (上位), size: 2, kind: unsigned }
            - { name: 2 バイト目 (下位), size: 2, kind: unsigned }
            - { name: 閉じの引用符, pale: true }
            - { name: 式の残り, size: 4, pale: true }
      values:
        - cells: [接頭辞, 式の残り]
          item: "例: `_binary X'3132' + 0`"
          code: 2
      result: "12594"
    - name: "`_binary X'3132' + 0`"
      rows:
        - name: 式
          cells:
            - { name: イントロデューサー, size: 8, pale: true }
            - { name: 接頭辞, size: 2, pale: true }
            - { name: 1 バイト目, size: 2, kind: text }
            - { name: 2 バイト目, size: 2, kind: text }
            - { name: 閉じの引用符, pale: true }
            - { name: 式の残り, size: 4, pale: true }
      values:
        - cells: [イントロデューサー, 式の残り]
          item: "例: `_binary X'3132' + 0`"
          code: 1
      result: "12"
```
