# ストレージエンジン

## 仕様

部品ごとにディレクトリを分け、各ディレクトリに README と論理モデルを置く。読む順は次のとおり

1. サーバーから見た境界: [001_boundary/](./001_boundary/README.md)
2. テーブルスペースとページ: [002_page/](./002_page/README.md)
3. バッファプール: [003_buffer/](./003_buffer/README.md)
4. B+Tree: [004_btree/](./004_btree/README.md)
5. redo ログ: [005_redo/](./005_redo/README.md)
6. undo ログと MVCC: [006_undo/](./006_undo/README.md)
7. ロック: [007_lock/](./007_lock/README.md)
8. トランザクション: [008_transaction/](./008_transaction/README.md)
9. DDL: [009_ddl/](./009_ddl/README.md)
10. 起動とクラッシュリカバリ: [010_recovery/](./010_recovery/README.md)
