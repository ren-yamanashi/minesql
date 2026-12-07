---
from:
  - 011_storage/004_btree/btree.md#インデックス
  - 011_storage/004_btree/btree.md#構成要素
  - 011_storage/004_btree/btree.md#レコード
  - 011_storage/004_btree/btree.md#MySQL の設計の要点
  - 011_storage/004_btree/btree.md#MineSQL の設計の要点
---

```yaml
band:
  unit: item
  rows:
    - name: クラスタ化インデックスのレコード
      cells:
        - name: 長さの配列
          text: 可変長カラムの長さを 1 バイトか 2 バイトで並べる。最初の可変長カラムの長さを起点に最も近い位置に置く
        - name: NULL ビットマップ
          dashed: true
          text: NULL を許すカラムの数から長さが決まる (MineSQL は常に 0 バイト)
        - name: 行バージョン
          dashed: true
          text: 1 バイト。バージョンありのときだけ置く
        - name: ヘッダー
          text: レコードヘッダー (5 バイト)
        - name: 主キー
          text: 主キーのカラム
        - name: トランザクション ID
          text: 6 バイト
        - name: ロールバックポインタ
          text: 7 バイト
        - name: 非キーのカラム
    - name: セカンダリインデックスのレコード
      cells:
        - { name: 長さの配列 }
        - { name: NULL ビットマップ, dashed: true }
        - { name: 行バージョン, dashed: true }
        - { name: ヘッダー, text: レコードヘッダー (5 バイト) }
        - { name: キーのカラム }
        - { name: 主キーの残り, text: キーに含まれない主キーのカラム }
    - name: ノードポインタ (ブランチノードのレコード)
      cells:
        - { name: 長さの配列 }
        - { name: NULL ビットマップ, dashed: true }
        - { name: 行バージョン, dashed: true }
        - { name: ヘッダー, text: レコードヘッダー (5 バイト) }
        - { name: 境界キー }
        - { name: 子ノード, text: 子ノードのページ番号 (4 バイト) }
  brackets:
    - from: クラスタ化インデックスのレコード > 長さの配列
      to: クラスタ化インデックスのレコード > ヘッダー
      label: 起点の前 (起点から先頭方向へ置く)
    - from: クラスタ化インデックスのレコード > 主キー
      to: クラスタ化インデックスのレコード > 非キーのカラム
      label: 起点の後ろ (カラムを置く)
```
