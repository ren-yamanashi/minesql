---
from:
  - 011_storage/005_redo/redo_log.md#redo ログレコード
---

```yaml
band:
  unit: byte
  rows:
    - name: 行バージョンの情報
      cells:
        - { name: フィールドの数, size: 2 }
        - { name: 論理的な位置, size: 2, repeat: true }
        - name: 物理的な位置
          size: 2
          repeat: true
          text: 追加したカラムなら 0x8000、削除したカラムなら 0x4000 を OR する
        - name: 追加・削除した行バージョン
          size: 1
          dashed: true
          repeat: true
          text: 追加したカラムなら追加した行バージョン (1)、削除したカラムなら削除した行バージョン (1) を続ける
  brackets:
    - from: 論理的な位置
      to: 追加・削除した行バージョン
      label: 追加・削除したカラムと、位置の変わったカラムのフィールドを並べる
```
