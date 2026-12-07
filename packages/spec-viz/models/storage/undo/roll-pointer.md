---
from:
  - 011_storage/006_undo/undo_log.md#undo ログレコード
---

```yaml
band:
  unit: bit
  perRow: 8
  rows:
    - name: ロールバックポインタ (7 バイト、上位のビットから 1 行に 8 ビット)
      cells:
        - { name: ビット 55, size: 1, kind: insert }
        - { name: ビット 48〜54, size: 7, kind: space }
        - { name: ビット 16〜47, size: 32, kind: page }
        - { name: ビット 0〜15, size: 16, kind: offset }
  kinds:
    insert:
      name: 挿入 undo ログかの印
    space:
      name: undo テーブルスペースの番号
    page:
      name: ページ番号
    offset:
      name: ページ内の位置
  above:
    - 数値の例
    - 値 =
    - 7 バイトは
```
