---
from:
  - 008_prepare/prepare.md#テーブル参照
  - 008_prepare/prepare.md#ディクショナリクライアント
---

```yaml
ranges:
  axis: トランザクションの開始から終わりまで
  length: 66
  rows:
    - name: トランザクション
      spans:
        - { from: 0, to: 66, name: トランザクション }
    - name: ステートメント
      spans:
        - { from: 0, to: 18, name: プリペア }
        - { from: 18, to: 33, name: 実行 }
        - { from: 39, to: 60, name: 次のステートメント }
    - name: テーブルの共有のメタデータロック
      apart: true
      spans:
        - { from: 3, to: 66, name: メタデータロック }
    - name: ディクショナリオブジェクト (定義)
      spans:
        - { from: 5, to: 33, name: ディクショナリオブジェクト }
    - name: 開いたテーブル
      spans:
        - { from: 7, to: 33, name: 開いたテーブル }
    - name: カラムの統計の共有のメタデータロック (MineSQL 特有)
      spans:
        - { from: 7, to: 12, name: 取得の間 }
  brackets:
    - over: メタデータロック
      label: 取ったロックはトランザクションの終わりまで持つ
    - over: ディクショナリオブジェクト
      label: ステートメントの終わりに解放する
    - over: 取得の間
      label: 取得の間だけ、カラムの統計の共有のメタデータロックを持つ
```
