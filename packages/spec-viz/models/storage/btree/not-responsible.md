---
from:
  - 011_storage/004_btree/btree.md#担わないこと
---

```yaml
links:
  left:
    title: B+Tree が担わないこと
    items:
      - 行ロックと、ロック待ちの調停
      - Read View による版の選択と、undo ログの書き込み
      - ページ外格納
      - 適応型ハッシュインデックス
      - 主キーのないテーブルのための隠しクラスタ化インデックス
      - 全文インデックスと空間インデックス
  right:
    title: 行うもの
    items:
      - ロック
      - undo ログと MVCC
      - MineSQL は持たない
  lines:
    - { left: 行ロックと、ロック待ちの調停, right: ロック }
    - { left: Read View による版の選択と、undo ログの書き込み, right: undo ログと MVCC }
    - { left: ページ外格納, right: MineSQL は持たない }
    - { left: 適応型ハッシュインデックス, right: MineSQL は持たない }
    - { left: 主キーのないテーブルのための隠しクラスタ化インデックス, right: MineSQL は持たない }
    - { left: 全文インデックスと空間インデックス, right: MineSQL は持たない }
```
