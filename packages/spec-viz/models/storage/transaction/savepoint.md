---
from:
  - 011_storage/008_transaction/transaction.md#セーブポイント
  - 011_storage/008_transaction/transaction.md#ステートメントの終わり
  - 011_storage/008_transaction/transaction.md#ロールバック
  - 011_storage/008_transaction/transaction.md#担わないこと
---

```yaml
ranges:
  axis: "`BEGIN` の中で 2 つのステートメントが書いた undo ログレコードの番号 (左ほど古い)"
  length: 6
  rows:
    - name: 1 つ目のステートメント
      spans:
        - { from: 0, to: 2, name: 番号 0 }
        - { from: 2, to: 4, name: 番号 1 }
    - name: 2 つ目のステートメント
      spans:
        - { from: 4, to: 6, name: 番号 2 }
    - name: 2 つ目のステートメントの開始時点のセーブポイント (番号 2)
      spans:
        - { at: 4 }
    - name: ステートメントのロールバックで戻すレコード
      apart: true
      spans:
        - { from: 4, to: 6, name: 番号 2 まで戻す }
    - name: 全体のロールバックで戻すレコード
      spans:
        - { from: 0, to: 6, name: 番号 0 まで戻す }
  brackets:
    - over: 番号 1
      label: ステートメントの終わりごとに、ストレージエンジンは今の undo ログレコードの番号を記録する
    - over: 番号 2 まで戻す
      label: undo ログレコードを新しい順に、セーブポイントの番号まで戻す
    - over: 番号 0 まで戻す
      label: 全体なら番号の下限は 0
```
