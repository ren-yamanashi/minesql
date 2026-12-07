---
from:
  - 001_protocol/reference/message_spec.md#SQL 実行 (Sql.StmtExecute)
  - 003_dispatcher/command_dispatcher.md#管理コマンド
at: コマンドは 14 個
---

| コマンド                    | MineSQL    |
| --------------------------- | ---------- |
| `ping`                      | 実装する   |
| `list_clients`              | 実装する   |
| `kill_client`               | 実装する   |
| `create_collection`         | 実装しない |
| `drop_collection`           | 実装しない |
| `ensure_collection`         | 実装しない |
| `modify_collection_options` | 実装しない |
| `get_collection_options`    | 実装しない |
| `create_collection_index`   | 実装しない |
| `drop_collection_index`     | 実装しない |
| `list_objects`              | 実装しない |
| `enable_notices`            | 実装する   |
| `disable_notices`           | 実装する   |
| `list_notices`              | 実装する   |
