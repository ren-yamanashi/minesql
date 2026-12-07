---
from:
  - 011_storage/003_buffer/buffer_pool.md#構成要素
  - 011_storage/003_buffer/buffer_pool.md#ブロック
  - 011_storage/003_buffer/buffer_pool.md#ページテーブル
---

```mermaid
classDiagram
    class BP["バッファプール"]
    class BLK["ブロック"] {
        状態: 空 / 使う準備ができた / ページが入っている
        入っているページの ID
        Pin: そのブロックを使っているスレッドの数
        ラッチ: ブロックごとの rw ロック
        I/O の状態: なし / 読み込み中 / 書き出し中 / 固定
        最初にアクセスした時刻
        最新の変更の LSN: ダーティーなときだけ
        最初の変更の LSN: ダーティーなときだけ
        ページの変更回数
    }
    class FREE["フリーリスト"]
    class LRU["LRU リスト"] {
        境目: New Sublist と Old Sublist を分ける
        追い出した回数
    }
    class FL["フラッシュリスト"]
    class PH["ページテーブル"] {
        大きさ: ブロック数の 2 倍
        rw ロック: 16 個
    }
    class PC["ページクリーナー"] {
        直前の周の書き出し速度の平均
    }
    class DW["二重書き込みバッファ"] {
        専用のファイル
        メモリ上のまとめ書きのバッチ
        まとめ書き用の区画: LRU の末尾から / フラッシュリストから
        単一ページ用の区画
    }
    FREE "1" o-- "0..*" BLK : ページが入っていないブロックを並べる
    LRU "1" o-- "0..*" BLK : ページが入っているブロックを並べる
    FL "1" o-- "0..*" BLK : ダーティーページのブロックを並べる
    PH "1" --> "0..*" BLK : ページ ID から引く
    BLK "ブロック数" --* "1" BP : 起動時に確保し、終了まで持つ
    BP *-- PC
    BP *-- DW
```
