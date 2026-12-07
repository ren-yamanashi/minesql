---
from:
  - 011_storage/001_boundary/storage_boundary.md#開いたテーブルへの操作
---

```yaml
ranges:
  axis: インデックスのレコードの並び (キーの順、キーと一致するレコードがあるとき)
  length: 12
  rows:
    - name: レコードとキー
      spans:
        - { from: 0, to: 4, name: キーより小さい }
        - { from: 4, to: 8, name: キーと一致 }
        - { from: 8, to: 12, name: キーより大きい }
    - name: 一致
      spans:
        - { from: 4, to: 6, text: カーソル }
        - { from: 6, to: 8, text: 一致する行だけ読む }
    - name: 以上
      spans:
        - { from: 4, to: 6, text: カーソル (読む行は制限しない) }
    - name: より大きい
      spans:
        - { from: 8, to: 10, text: カーソル (読む行は制限しない) }
    - name: 以下
      spans:
        - { from: 6, to: 8, text: カーソル (読む行は制限しない) }
    - name: より小さい
      spans:
        - { from: 2, to: 4, text: カーソル (読む行は制限しない) }
    - name: 前方が一致する最後
      spans:
        - { from: 4, to: 6, text: 前方が一致する行だけ読む }
        - { from: 6, to: 8, text: カーソル }
    - name: 前方が一致する最後かその前
      spans:
        - { from: 6, to: 8, text: カーソル (読む行は制限しない) }
    - name: キーなし
      apart: true
      spans:
        - { from: 0, to: 12, name: インデックスの全部 }
    - name: 先頭の行を読む
      spans:
        - { from: 0, to: 2, text: カーソル }
    - name: 末尾の行を読む
      spans:
        - { from: 10, to: 12, text: カーソル }
  brackets:
    - over: キーと一致
      label: キーに前方のカラムだけを渡すときは、渡したカラムだけで比べる
```
