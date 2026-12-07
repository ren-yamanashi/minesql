---
from:
  - 011_storage/002_page/tablespace_page.md#テーブルごとのテーブルスペースの作成と削除
  - 011_storage/002_page/tablespace_page.md#担うこと
---

```mermaid
flowchart TD
    subgraph create ["テーブルの作成の要求"]
        C1["(1) ディクショナリヘッダーの最大 ID を 1 進め、新しいテーブルスペース ID にする"] --> C2["(2) 初期のページ数でファイルを作り、戻せない操作として DDL ログに記録する"]
        C2 --> C3["(3) 先頭のページに FSP ヘッダーと extent 記述子を書き、最初の inode ページを初期化する"]
        C3 --> C4["(4) 各インデックスのブランチとリーフの segment を作り、ルートページを割り当てる"]
        C4 --> C5["(5) ルートページ番号をテーブルの定義に書き戻す"]
    end
    subgraph drop ["テーブルの削除"]
        D1["ファイルの削除を DDL ログに記録する"] --> D2["コミットの後の再生でファイルを消す"]
    end
```
