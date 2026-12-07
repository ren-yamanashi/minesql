---
from:
  - 011_storage/008_transaction/transaction.md#ID のカウンタ
  - 011_storage/008_transaction/transaction.md#起動時の ID のカウンタ
  - 011_storage/008_transaction/transaction.md#MySQL の設計の要点
---

```yaml
ranges:
  axis: ID のカウンタの値 (トランザクション ID とトランザクション番号を払い出す 1 つの通し番号)
  length: 12
  rows:
    - name: ページに書く値 (256 の倍数。左端が最後に書いた値)
      spans:
        - { at: 0 }
        - { at: 4 }
        - { at: 8 }
    - name: 最後にページに書いた後に払い出した値
      spans:
        - {
            from: 0,
            to: 3,
            name: 書き出していない値,
            text: ID は読み書きに切り替えるとき、番号はコミットのときに払い出す,
          }
    - name: 起動時に足す値
      apart: true
      spans:
        - { from: 0, to: 8, name: 2 × 256 }
    - name: 起動時に次に払い出す値
      spans:
        - { at: 8 }
  brackets:
    - over: 書き出していない値
      label: 起動時に余裕を足すので、書き出していない分の ID を払い出し直さない
    - over: 2 × 256
      label: ID と番号は別々のスレッドが並行して払い出せるので、足す量を 2 倍にする
```
