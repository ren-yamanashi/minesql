---
from:
  - 001_protocol/communication_flow.md#カラム定義の値
---

```yaml
band:
  unit: bit
  rows:
    - name: "`flags`"
      cells:
        - name: AUTO_INCREMENT 0x0100
          text: カラムが `AUTO_INCREMENT` を持つ
        - name: MULTIPLE_KEY 0x0080
          text: カラムが、主キー以外のインデックスの先頭のカラムで、UNIQUE_KEY に当たらない
        - name: UNIQUE_KEY 0x0040
          text: カラムが、主キー以外のユニークインデックスの唯一のカラム
        - name: PRIMARY_KEY 0x0020
          text: カラムが主キーに含まれる
        - name: NOT_NULL 0x0010
          text: カラムが NULL を持てない (MineSQL のカラムは全て当たる)
        - name: 型ごとのビット 0x0001
          at: 8
          pale: true
          dashed: true
          text: MineSQL の値の型では立たない
  examples:
    - name: "`id`"
      lit:
        - AUTO_INCREMENT 0x0100
        - PRIMARY_KEY 0x0020
        - NOT_NULL 0x0010
      result: "0x0130"
    - name: "`name`"
      lit:
        - MULTIPLE_KEY 0x0080
        - NOT_NULL 0x0010
      result: "0x0090"
```
