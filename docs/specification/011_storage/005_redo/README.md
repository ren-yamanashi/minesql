# redo ログ

## 仕様

mini-transaction、ログバッファと書き込み、チェックポイントを書く (クラッシュリカバリでの適用は [起動とクラッシュリカバリ](../010_recovery/README.md) に書く)

1. redo ログの論理モデル: [redo_log.md](./redo_log.md)
   - MySQL のソースとの対応: [reference/redo_log_spec.md](./reference/redo_log_spec.md)
