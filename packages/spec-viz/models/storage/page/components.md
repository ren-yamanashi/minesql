---
from:
  - 011_storage/002_page/tablespace_page.md#構成要素
  - 011_storage/002_page/tablespace_page.md#extent と空きの管理
  - 011_storage/002_page/tablespace_page.md#segment
---

```mermaid
classDiagram
    class テーブルスペース {
        ID
        種類
        ページ数
        フラグ
    }
    class テーブルスペースの種類 {
        <<enumeration>>
        システムテーブルスペース
        共有テーブルスペース
        テーブルごとのテーブルスペース
        undo テーブルスペース
    }
    class FSPヘッダー["FSP ヘッダー"] {
        ページ数
        フリーリミット
        extent のリスト
        次に振る segment ID
        inode ページのリスト
    }
    class extent {
        状態
        ページごとの free bit
    }
    class extentの状態["extent の状態"] {
        <<enumeration>>
        未初期化
        FREE
        FREE_FRAG
        FULL_FRAG
        segment が専有
        segment に貸し出し
    }
    class segment
    class inode["inode (segment の管理情報)"] {
        segment ID
        専有する extent のリスト
        frag ページの配列
    }
    class ページ["ページ (固定長の読み書きの単位)"]
    class ヘッダー {
        チェックサム
        ページ番号
        前のページ番号
        次のページ番号
        Page LSN
        ページ型
        テーブルスペース ID
    }
    class トレーラー {
        チェックサム
        Page LSN の下位 4 バイト
    }
    class BTree["B+Tree"]
    テーブルスペース --> テーブルスペースの種類
    テーブルスペース "1" *-- "1" FSPヘッダー : 先頭のページに置く
    テーブルスペース "1" *-- "*" extent
    テーブルスペース "1" *-- "*" segment
    extent --> extentの状態
    extent "1" *-- "64" ページ
    segment "1" *-- "1" inode
    segment "0..1" -- "*" extent : 専有する
    segment "1" o-- "0..32" ページ : frag ページ
    ページ "1" *-- "1" トレーラー
    ページ "1" *-- "1" ヘッダー
    BTree --> "1" segment : リーフ用
    BTree --> "1" segment : ブランチ用 (ルートを含む)
```
