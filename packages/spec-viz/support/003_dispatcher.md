# コマンドディスパッチャ の MySQL 機能への対応

## 対応表

- 一部 リクエストの種別: ディスパッチャが種別ごとのリクエストハンドラに振り分けるリクエスト (出どころ: docs/specification/003_dispatcher/command_dispatcher.md:10)
  - ○ SQL ステートメントの実行: namespace `sql` の `StmtExecute` で、`args` を埋め込んだステートメントを内部セッションで実行する (出どころ: docs/specification/003_dispatcher/command_dispatcher.md:41)
  - ○ 管理コマンドの実行: namespace `mysqlx` の `StmtExecute` (出どころ: docs/specification/003_dispatcher/command_dispatcher.md:42)
  - ○ Expect ブロック: `Expect.Open` / `Expect.Close` による、パイプラインされたリクエストの実行 (出どころ: docs/specification/003_dispatcher/command_dispatcher.md:17)
  - × ドキュメントモデルのリクエスト: CRUD メッセージとビュー操作を SQL に変換して実行すること (出どころ: docs/specification/003_dispatcher/command_dispatcher.md:23)
  - × プロトコルのプリペアドステートメントとカーソル: `Prepare` / `Execute` / `Deallocate` と `Cursor.Open` / `Fetch` / `Close` (出どころ: docs/specification/003_dispatcher/command_dispatcher.md:26)
- 一部 管理コマンド: SQL を使わずにサーバーの機能を呼ぶ X Plugin のコマンド (出どころ: docs/specification/003_dispatcher/command_dispatcher.md:154)
  - ○ `ping`: 接続の生存確認 (出どころ: docs/specification/003_dispatcher/command_dispatcher.md:154)
  - ○ `list_clients`: 接続の一覧 (出どころ: docs/specification/003_dispatcher/command_dispatcher.md:154)
  - ○ `kill_client`: 接続の切断 (出どころ: docs/specification/003_dispatcher/command_dispatcher.md:154)
  - ○ `enable_notices`: Notice の有効化 (出どころ: docs/specification/003_dispatcher/command_dispatcher.md:154)
  - ○ `disable_notices`: Notice の無効化 (出どころ: docs/specification/003_dispatcher/command_dispatcher.md:154)
  - ○ `list_notices`: Notice の一覧 (出どころ: docs/specification/003_dispatcher/command_dispatcher.md:154)
  - × コレクション系の管理コマンド: `create_collection` / `drop_collection` / `ensure_collection` / `modify_collection_options` / `get_collection_options` / `create_collection_index` / `drop_collection_index` (出どころ: docs/specification/001_protocol/reference/message_spec.md:153)
  - × `list_objects`: 実装する管理コマンドは接続と Notice に関する 6 つだけ (出どころ: docs/specification/003_dispatcher/command_dispatcher.md:154)
- 一部 Expect ブロックの条件: ブロックの中のリクエストを実行する条件 (出どころ: docs/specification/003_dispatcher/command_dispatcher.md:140)
  - ○ `no_error`: 先行するリクエストが失敗したら後続を失敗させる (出どころ: docs/specification/003_dispatcher/command_dispatcher.md:140)
  - × `field_exist`: 指定した protobuf のフィールドをサーバーが扱えるかの機能検出 (出どころ: docs/specification/003_dispatcher/command_dispatcher.md:140)
  - × `docid_generated`: ドキュメントモデル向けの条件 (出どころ: docs/specification/003_dispatcher/command_dispatcher.md:140)
- × `COM_*` 層: プラグイン向けの command service を通して classic protocol と共通のコマンドの入口に入る層を持たず、ディスパッチャの依頼先が内部セッションに直結する (出どころ: docs/specification/003_dispatcher/reference/command_dispatcher_spec.md:203)

## ○/× で表せないもの

- `list_clients` と `kill_client` の対象: `SUPER` に相当する権限を持たないため、常に同じアカウントの接続だけ (MySQL は `SUPER` を持つアカウントなら全ての接続) (出どころ: docs/specification/003_dispatcher/command_dispatcher.md:155)
- `args` の `V_NULL` の埋め込み: MySQL と同じく `NULL` を埋め込むが、MineSQL のパーサーは NULL のリテラルを持たないので構文エラー (`ER_PARSE_ERROR`) になる (出どころ: docs/specification/003_dispatcher/reference/command_dispatcher_spec.md:67)
