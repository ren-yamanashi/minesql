---
from:
  - 008_prepare/type_rules.md#文字列と数値の変換
---

```yaml
band:
  unit: char
  kinds:
    number:
      name: 数値として読める先頭の部分 (小数部と指数を含む、整数に丸める)
    rest:
      name: 読めない文字 (警告 WARN_DATA_TRUNCATED)
  examples:
    - name: "`'12.6'`"
      rows:
        - name: 代入する文字列
          cells:
            - { name: 開きの引用符, pale: true }
            - { name: 読める部分, size: 4, kind: number }
            - { name: 閉じの引用符, pale: true }
      values:
        - cells: [開きの引用符, 閉じの引用符]
          item: "例: `'12.6'`"
          code: 1
      result: "13"
    - name: "`'12abc'`"
      rows:
        - name: 代入する文字列
          cells:
            - { name: 開きの引用符, pale: true }
            - { name: 読める部分, size: 2, kind: number }
            - { name: 読めない文字, size: 3, kind: rest }
            - { name: 閉じの引用符, pale: true }
      values:
        - cells: [開きの引用符, 閉じの引用符]
          item: "例: `'12.6'`"
          code: 2
      result: 12 (警告 WARN_DATA_TRUNCATED)
    - name: "`'2.5'`"
      rows:
        - name: 代入する文字列
          cells:
            - { name: 開きの引用符, pale: true }
            - { name: 読める部分, size: 3, kind: number }
            - { name: 閉じの引用符, pale: true }
      values:
        - cells: [開きの引用符, 閉じの引用符]
          item: ちょうど中間の値は
          code: 1
      result: 3 (ちょうど中間の値は 0 から遠い側に丸める)
    - name: "`'-2.5'`"
      rows:
        - name: 代入する文字列
          cells:
            - { name: 開きの引用符, pale: true }
            - { name: 読める部分, size: 4, kind: number }
            - { name: 閉じの引用符, pale: true }
      values:
        - cells: [開きの引用符, 閉じの引用符]
          item: ちょうど中間の値は
          code: 2
      result: -3 (ちょうど中間の値は 0 から遠い側に丸める)
```
