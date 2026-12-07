---
from:
  - 001_protocol/communication_flow.md#カラム定義の値
---

```yaml
band:
  unit: item
  rows:
    - name: "`flags`"
      cells:
        - name: "型ごとのビット\n0x0001"
          pale: true
          dashed: true
          text: MineSQL の値の型では立たない
        - name: "NOT_NULL\n0x0010"
          text: カラムが NULL を持てない (MineSQL のカラムは全て当たる)
        - name: "PRIMARY_KEY\n0x0020"
          text: カラムが主キーに含まれる
        - name: "UNIQUE_KEY\n0x0040"
          text: カラムが、主キー以外のユニークインデックスの唯一のカラム
        - name: "MULTIPLE_KEY\n0x0080"
          text: カラムが、主キー以外のインデックスの先頭のカラムで、UNIQUE_KEY に当たらない
        - name: "AUTO_INCREMENT\n0x0100"
          text: カラムが `AUTO_INCREMENT` を持つ
  examples:
    - name: "`id`"
      lit:
        - "NOT_NULL\n0x0010"
        - "PRIMARY_KEY\n0x0020"
        - "AUTO_INCREMENT\n0x0100"
      result: "0x0130"
    - name: "`name`"
      lit:
        - "NOT_NULL\n0x0010"
        - "MULTIPLE_KEY\n0x0080"
      result: "0x0090"
```
