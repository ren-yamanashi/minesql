---
from:
  - 011_storage/006_undo/undo_log.md#undo ログレコード
---

```yaml
band:
  unit: bit
  perRow: 8
  rows:
    - name: 更新と削除マークの undo ログレコードの型 (上位のビットから)
      cells:
        - { name: "0x80", size: 1, kind: extern }
        - { name: "0x40", size: 1, kind: more, text: 立つときだけ、型の後ろに付加の印を置く }
        - {
            name: 更新の情報 × 16,
            size: 2,
            kind: info,
            text: "1: どのインデックスのキーのカラムも変えない、2: どのカラムの長さも変えない",
          }
        - {
            name: 下位 4 ビット,
            size: 4,
            kind: kind,
            text: 11 は挿入、12 は既存の行の更新、13 は削除マークつきの行の更新、14 は削除マーク,
          }
  kinds:
    extern:
      name: ページ外のカラムを変えたかの印
    more:
      name: 付加の印を置くか
    info:
      name: 更新の情報 (2 つのビットの和)
    kind:
      name: 種類
```
