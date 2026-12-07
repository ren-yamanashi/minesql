---
from:
  - 008_prepare/type_rules.md#文字列と数値の変換
  - 008_prepare/type_rules.md#型の決め方
---

```yaml
band:
  unit: char
  kinds:
    space:
      name: 飛ばす先頭の空白
    number:
      name: 数値として読める先頭の部分 (浮動小数点にする)
    rest:
      name: 読めない文字 (警告 ER_TRUNCATED_WRONG_VALUE)
    trail:
      name: 末尾の空白 (警告を出さない)
  examples:
    - name: "`'12abc' + 0`"
      rows:
        - name: 式
          cells:
            - { name: 開きの引用符, pale: true }
            - { name: 読める部分, size: 2, kind: number }
            - { name: 読めない文字, size: 3, kind: rest }
            - { name: 閉じの引用符, pale: true }
            - { name: 式の残り, size: 4, pale: true }
      values:
        - cells: [開きの引用符, 式の残り]
          item: "例: `'12abc' + 0`"
          code: 1
      result: 12 (警告 ER_TRUNCATED_WRONG_VALUE)
    - name: "`' 12 ' + 0`"
      rows:
        - name: 式
          cells:
            - { name: 開きの引用符, pale: true }
            - { name: 先頭の空白, kind: space }
            - { name: 読める部分, size: 2, kind: number }
            - { name: 末尾の空白, kind: trail }
            - { name: 閉じの引用符, pale: true }
            - { name: 式の残り, size: 4, pale: true }
      values:
        - cells: [開きの引用符, 式の残り]
          item: "例: `'12abc' + 0`"
          code: 2
      result: 12 (警告なし)
    - name: "`'abc' + 0`"
      rows:
        - name: 式
          cells:
            - { name: 開きの引用符, pale: true }
            - { name: 読めない文字, size: 3, kind: rest }
            - { name: 閉じの引用符, pale: true }
            - { name: 式の残り, size: 4, pale: true }
      values:
        - cells: [開きの引用符, 式の残り]
          item: "例: `'12abc' + 0`"
          code: 3
      result: 0 (警告 ER_TRUNCATED_WRONG_VALUE)
```
