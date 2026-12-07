---
from:
  - 006_dictionary/data_dictionary.md#起動時の初期化
  - 006_dictionary/data_dictionary.md#起動時の初期化の手順
---

```yaml
band:
  unit: item
  rows:
    - name: MySQL
      cells:
        - { name: "0", kind: fsp }
        - { name: "1", kind: ibuf }
        - { name: "2", kind: inode }
        - { name: "3", kind: sdi }
        - { name: 4〜45, kind: root }
        - { name: "46", kind: inode }
        - { name: 47〜88, kind: root }
        - { name: "89", kind: inode }
        - { name: 90〜, kind: root, dashed: true }
    - name: MineSQL
      cells:
        - { name: "0", kind: fsp }
        - { name: "1", kind: inode, at: 2 }
        - { name: 2〜44, kind: root, at: 4 }
        - { name: "45", kind: inode }
        - { name: 46〜87, kind: root }
        - { name: "88", kind: inode }
        - { name: 89〜, kind: root, dashed: true }
  kinds:
    fsp:
      name: FSP ヘッダー
    ibuf:
      name: 変更バッファのビットマップ
    sdi:
      name: SDI のインデックスのルート
    inode:
      name: inode のページ
    root:
      name: ルートページ
  above:
    - inode のページに当たるのは
```
