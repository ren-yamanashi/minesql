---
from:
  - 011_storage/006_undo/undo_log.md#undo ログ
---

```yaml
band:
  unit: item
  perRow: 4
  rows:
    - name: undo ログの先頭ページ (MineSQL、ページの先頭からのバイト)
      cells:
        - { name: "0〜37: ヘッダー", size: 1, kind: page }
        - { name: "38〜55: undo ページのヘッダー", size: 1 }
        - { name: "56〜85: undo ログの segment のヘッダー", size: 1 }
        - { name: "86〜131: undo ログヘッダー", size: 1 }
        - { name: "132〜: undo ログレコード", size: 1, repeat: true }
        - { name: 空き, size: 1, pale: true }
        - { name: "末尾の 8 バイト: トレーラー", size: 1, kind: page }
  kinds:
    page:
      name: どのページにも共通
```
