---
from:
  - 008_prepare/prepare.md#テーブル参照
  - 008_prepare/prepare.md#ディクショナリクライアント
---

```yaml
ranges:
  axis: トランザクションの開始から終わりまで
  length: 22
  rows:
    - name: トランザクション
      spans:
        - { from: 0, to: 22, name: トランザクション }
    - name: ステートメント
      spans:
        - { from: 0, to: 6, name: プリペア }
        - { from: 6, to: 11, name: 実行 }
        - { from: 13, to: 20, name: 次のステートメント }
    - name: テーブルの共有のメタデータロック
      apart: true
      spans:
        - { from: 2, to: 22, name: メタデータロック }
    - name: ディクショナリオブジェクト (定義)
      spans:
        - { from: 3, to: 11, name: ディクショナリオブジェクト }
    - name: 開いたテーブル
      spans:
        - { from: 4, to: 11, name: 開いたテーブル }
    - name: カラムの統計の共有のメタデータロック (MineSQL 特有)
      spans:
        - { from: 4, to: 6, name: 取得の間 }
  brackets:
    - over: メタデータロック
      label: 取ったロックはトランザクションの終わりまで持つ
    - over: ディクショナリオブジェクト
      label: ステートメントの終わりに解放する
    - over: 取得の間
      label: 取得の間だけ、カラムの統計の共有のメタデータロックを持つ
```
