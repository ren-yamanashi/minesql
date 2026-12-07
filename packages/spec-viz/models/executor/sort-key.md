---
from:
  - 010_executor/executor.md#ORDER BY と LIMIT
  - 010_executor/executor.md#ソートバッファと一時ファイル
---

```yaml
band:
  unit: byte
  rows:
    - name: 整数
      cells:
        - name: 値
          size: 8
          text: 64 ビットの値をビッグエンディアンで並べ、先頭バイトの符号ビットを反転する
    - name: 浮動小数点
      cells:
        - name: 値
          size: 8
          text: 64 ビットの浮動小数点のビット列を、正なら符号ビットを立て、負なら全ビットを反転して、ビッグエンディアンで並べる
    - name: 文字列
      cells:
        - name: 長さ
          size: 4
          text: キー全体の長さ (この 4 バイトを含む、リトルエンディアン)
        - name: 重み
          size: 可変
          text: 照合順序の重み
  examples:
    - name: "1"
      values:
        - cells: [整数 > 値]
          item: 整数の例
          code: 1
          split: " "
    - name: "-1"
      values:
        - cells: [整数 > 値]
          item: 整数の例
          code: 2
          split: " "
```
