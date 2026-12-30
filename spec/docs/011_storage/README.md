# ストレージエンジン

## 仕様

部品ごとにディレクトリを分け、各ディレクトリに README と論理モデルを置く。読む順は次のとおり

1. サーバーから見た境界: [001_boundary/](./001_boundary/README.md)
2. テーブルスペース: [002_tablespace/](./002_tablespace/README.md)
3. バッファプール: [003_buffer/](./003_buffer/README.md)
4. B+Tree: [004_btree/](./004_btree/README.md)
5. redo ログ: [005_redo/](./005_redo/README.md)
6. undo ログ: [006_undo/](./006_undo/README.md)
7. MVCC: [007_mvcc/](./007_mvcc/README.md)
8. ロック: [008_lock/](./008_lock/README.md)
9. トランザクション: [009_transaction/](./009_transaction/README.md)
10. DDL: [010_ddl/](./010_ddl/README.md)
11. クラッシュリカバリ: [011_recovery/](./011_recovery/README.md)

## 部品の関連

### 行の読み書きとコミット

```mermaid
flowchart TD
    subgraph se ["ストレージエンジン"]
        BD["サーバーから見た境界"]
        PG["テーブルスペース"]
        BP["バッファプール"]
        BT["B+Tree"]
        RD["redo ログ"]
        UD["undo ログ"]
        MV["MVCC"]
        LK["ロック"]
        TX["トランザクション"]
    end
    BD -->|"行を読み書きする"| BT
    BD -->|"ロックを要求する"| LK
    BT -->|"ページを要求し、解放する"| PG
    BT -->|"ページを要求する"| BP
    BT -->|"ページを変える"| RD
    BT -->|"変更前の値を書く"| UD
    UD -->|"ロールバックポインタを返す"| BT
    BT -->|"付け替えと継承を要求する"| LK
    UD -->|"undo ページの変更を記録する"| RD
    UD -->|"ページを足す"| PG
    MV -->|"レコードを読み、要らないレコードを消す"| BT
    MV -->|"undo ログレコードを読み、undo ログを解放する"| UD
    MV -->|"進行中の一覧をコピーする"| TX
    TX -->|"コミットを記録する"| UD
    TX -->|"行ロックを解放する"| LK
    TX -->|"LSN までの同期を待つ"| RD
    TX -->|"ID のカウンタを書き出す"| PG
    LK -->|"ID でトランザクションを引く"| TX
    BP -->|"ページを読み書きする"| PG
    BP -->|"書く前に redo ログを同期する"| RD
    RD -->|"変えたページを入れる"| BP
```

### 起動・リカバリと DDL

DDL のステートメントのときと、起動と正常終了のときにだけ動く関連

```mermaid
flowchart TD
    subgraph se ["ストレージエンジン"]
        RC["クラッシュリカバリ"]
        DD["DDL"]
        PG["テーブルスペース"]
        BP["バッファプール"]
        BT["B+Tree"]
        RD["redo ログ"]
        UD["undo ログ"]
        MV["MVCC"]
        TX["トランザクション"]
    end
    DD -->|"テーブルスペースを作る・消す"| PG
    DD -->|"B+Tree を作る・消す"| BT
    DD -->|"一括ロードの印を書く"| RD
    DD -->|"作ったページを書き出す"| BP
    RC -->|"チェックポイントから読む"| RD
    RC -->|"ページに適用する"| PG
    RC -->|"コピーを読む"| BP
    RC -->|"トランザクションを作り直す"| UD
    RC -->|"切り捨てをやり直し、パージを始める"| MV
    RC -->|"一覧に入れる"| TX
    RC -->|"DDL ログを再生する"| DD
```
