# X Plugin のメッセージ処理の振る舞い (補足)

- [message_spec.md](./message_spec.md) から分けた、X Plugin の実装の振る舞いの記録 (実測値、doc コメントと実装の差、状態ごとの例外的な応答)
- `.proto` ファイルが定める契約ではないが、クライアントはこの振る舞いも前提にしうるため、MineSQL も互換の要件として同じ応答をする
  - ただし、MineSQL は圧縮を持たないので、`CapabilitiesGet` の応答から `compression` を除く
- 実装時の参照資料で、読む順には含めない

## capability の実測値

- 下の実測は MySQL 8.0.39 のものだが、8.4 のソースでも capability の構成は同じ 8 個
  - そのうち `session_connect_attrs` は設定専用 (取得不可) のため、一覧には現れない
  - `authentication.mechanisms` の値は安全な接続 (TLS または Unix ソケット) かどうかで変わる
  - 参照:
    - [client.cc の capabilities_configurator](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/plugin/x/src/client.cc#L199-L221)
    - [handler_connection_attributes.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/plugin/x/src/capabilities/handler_connection_attributes.h#L37-L39)

<details><summary>実測: CapabilitiesGet のレスポンス (MySQL 8.0.39、TCP の非 TLS 接続)</summary>

```txt
capabilities {
  name: "tls"
  value {
    type: SCALAR
    scalar {
      type: V_BOOL
      v_bool: false
    }
  }
}
capabilities {
  name: "authentication.mechanisms"
  value {
    type: ARRAY
    array {
      value {
        type: SCALAR
        scalar {
          type: V_STRING
          v_string {
            value: "MYSQL41"
          }
        }
      }
      value {
        type: SCALAR
        scalar {
          type: V_STRING
          v_string {
            value: "SHA256_MEMORY"
          }
        }
      }
    }
  }
}
capabilities {
  name: "doc.formats"
  value {
    type: SCALAR
    scalar {
      type: V_STRING
      v_string {
        value: "text"
      }
    }
  }
}
capabilities {
  name: "client.interactive"
  value {
    type: SCALAR
    scalar {
      type: V_BOOL
      v_bool: false
    }
  }
}
capabilities {
  name: "compression"
  value {
    type: OBJECT
    obj {
      fld {
        key: "algorithm"
        value {
          type: ARRAY
          array {
            value {
              type: SCALAR
              scalar {
                type: V_STRING
                v_string {
                  value: "deflate_stream"
                }
              }
            }
            value {
              type: SCALAR
              scalar {
                type: V_STRING
                v_string {
                  value: "lz4_message"
                }
              }
            }
            value {
              type: SCALAR
              scalar {
                type: V_STRING
                v_string {
                  value: "zstd_stream"
                }
              }
            }
          }
        }
      }
    }
  }
}
capabilities {
  name: "node_type"
  value {
    type: SCALAR
    scalar {
      type: V_STRING
      v_string {
        value: "mysql"
      }
    }
  }
}
capabilities {
  name: "client.pwd_expire_ok"
  value {
    type: SCALAR
    scalar {
      type: V_BOOL
      v_bool: false
    }
  }
}
```

```

</details>

## 公式クライアントの認証メカニズムの自動選択

- プロトコルとしての既定のメカニズムはない (`mech_name` は required フィールドで、クライアントが必ず明示する)
- 公式クライアントライブラリでメカニズムを指定しなかった場合は自動選択 (`AUTO`) になり、安全な接続 (TLS または Unix ソケット) なら `SHA256_MEMORY` → `PLAIN` → `MYSQL41`、そうでなければ `SHA256_MEMORY` → `MYSQL41` の順に成功するまで試行する
- 参照:
  - [plugin/x/client/xsession_impl.cc の `get_methods_sequence_from_auto`](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/plugin/x/client/xsession_impl.cc#L969-L996)
  - [同ファイルの安全な接続の判定](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/plugin/x/client/xsession_impl.cc#L877-L879)

## 再認証待ちの接続が受け付けるメッセージ

- `Session.Close` のあと、接続は再認証待ちの状態に戻る
- この状態で `AuthenticateStart` / `AuthenticateContinue` 以外のメッセージを送ると、`Connection.Close` であっても FATAL の `Error` (code 5000 "Invalid message") が返り接続が切断される
  - 初回の認証前 (接続直後) とは扱いが異なり、そちらでは `Connection.Close` に `Ok` ("bye!") が返って正常に閉じる
  - 参照:
    - [session.cc の handle_auth_message](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/plugin/x/src/session.cc#L141-L202)
    - [client.cc の handle_message (初回認証前の処理)](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/plugin/x/src/client.cc#L264-L337)
- 例外として、`session_connect_attrs` capability のみを含む `CapabilitiesSet` はこの状態でも受け付けられる (他の capability を含むと FATAL の `Error` が返る)
  - 参照:
    - [client.cc の handle_session_connect_attr_set](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/plugin/x/src/client.cc#L244-L262)

## doc コメントと実装の差

- `INSERT` へのレスポンス
  - mysqlx_resultset.proto の doc コメントは「`INSERT` は通常リザルトセットを送らず `FetchDone` のみになる」としている
  - 実装はリザルトセットのメタデータを送った場合にしか `FetchDone` を送らないため、実際の `INSERT` へのレスポンスは Notice と `StmtExecuteOk` だけで `FetchDone` は含まれない
  - 参照:
    - [mysqlx_resultset.proto の doc コメント](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/plugin/x/protocol/protobuf/mysqlx_resultset.proto#L90-L94)
    - [streaming_command_delegate.cc の start_result_metadata](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/plugin/x/src/streaming_command_delegate.cc#L125-L138)
    - [handle_ok](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/plugin/x/src/streaming_command_delegate.cc#L503-L523)
- `ColumnMetaData.catalog`
  - `.proto` の doc コメントは「設定されることを期待するな」と書いているが、実装は `compact_metadata` でない場合に固定値 `"def"` を設定する
  - 参照:
    - [mysqlx_resultset.proto の catalog](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/plugin/x/protocol/protobuf/mysqlx_resultset.proto#L526-L530)
    - [streaming_command_delegate.cc の field_metadata](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/plugin/x/src/streaming_command_delegate.cc#L309-L313)

- [WL#8338](https://dev.mysql.com/worklog/task/?id=8338) の要件にある GTID
  - [WL#8338](https://dev.mysql.com/worklog/task/?id=8338) は「成功時の OK メッセージに Affected Rows、GTID (有効な場合)、その他のメタデータを含める」を要件にしているが、X Protocol には GTID を運ぶ項目がない
    - `SessionStateChanged` の `Parameter` は `CURRENT_SCHEMA` から `GENERATED_DOCUMENT_IDS` までで、GTID に相当する値はなく、X Plugin のソースにも GTID を送る処理はない (`gtid` が現れるのは SQL 関数名の表だけ)
  - GTID を応答に含める仕組みがあるのは classic protocol で、OK パケットのセッション状態トラッカー (`SESSION_TRACK_GTIDS`) をシステム変数 `session_track_gtids` で有効にしたときだけ
  - 参照:
    - [mysqlx_notice.proto の SessionStateChanged.Parameter](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/plugin/x/protocol/protobuf/mysqlx_notice.proto#L169-L181)
    - [mysql_com.h の SESSION_TRACK_GTIDS](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/include/mysql_com.h#L1075)
    - [sys_vars.cc の session_track_gtids](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sys_vars.cc#L1593-L1594)

## 不正なメッセージへの応答

- 長さ 0 のフレーム (ペイロードなし) には FATAL の `Error` (`ER_X_BAD_MESSAGE` "Messages without payload are not supported") が返り、接続が切断される (認証前の不正なメッセージと同じ扱い)
  - 参照:
    - [protocol_decoder.cc の read_and_decode_impl](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/plugin/x/src/ngs/protocol_decoder.cc#L154-L157)
    - [client.cc の run (デコードエラーを FATAL で返して切断)](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/plugin/x/src/client.cc#L617-L624)
- 認証前に送った `Session.Reset` は無視される
  - 参照:
    - [client.cc の handle_message](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/plugin/x/src/client.cc#L296-L299)
- 未知の種別、または今の状態で扱えない種別のメッセージへのレスポンスは、認証の前後で異なる
  - 認証前: FATAL の `Error` (code 5000 `ER_X_BAD_MESSAGE` "Invalid message") が返り、接続が切断される
  - 認証後: 通常の `Error` (code 1047 `ER_UNKNOWN_COM_ERROR` "Unexpected message received") が返り、セッションは継続する
  - 参照:
    - [client.cc の handle_message](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/plugin/x/src/client.cc#L264-L337)
    - [xpl_dispatcher.cc の dispatch](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/plugin/x/src/xpl_dispatcher.cc#L118-L119)
- 認証後に送った `CapabilitiesSet` も同じく通常の `Error` (code 1047) で拒否される
  - 参照:
    - [xpl_dispatcher.cc の dispatch](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/plugin/x/src/xpl_dispatcher.cc#L46-L119)

## 論理モデルの主張とソースの対応

論理モデルの文書から移した、各主張に対応する MySQL のソースへの参照

### [communication_flow.md](../communication_flow.md) より

- サーバーは接続を受け付けた時点で相手を知り、クライアントからのメッセージを待たずに `ServerHello` の Notice を送る
  - [client.cc の Client::on_accept](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/plugin/x/src/client.cc#L450)
  - [ServerHello の送信](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/plugin/x/src/client.cc#L487-L489)
- この手続きは認証より前にだけ行える
  - [xpl_dispatcher.cc の dispatch](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/plugin/x/src/xpl_dispatcher.cc#L46-L119)
- SQL 実行の流れ (実行ステータスの Notice の内訳と順序)
  - [streaming_command_delegate.cc の handle_ok](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/plugin/x/src/streaming_command_delegate.cc#L503-L523)
  - [custom_command_delegates.cc の try_send_notices](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/plugin/x/src/custom_command_delegates.cc#L113-L128)
  - [streaming_command_delegate.cc の defer_on_warning](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/plugin/x/src/streaming_command_delegate.cc#L556-L579)

### [message_spec.md](./message_spec.md) より

- `CapabilitiesSet`: capability の変更をリクエストし、`Ok` または `Error` が返る (例: `tls: true` を送って TLS 接続へ切り替える)
  - [configurator.cc の存在しない名前の扱い](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/plugin/x/src/capabilities/configurator.cc#L91-L92)
- MySQL 8.4 の X Plugin が持つ capability は 8 個
  - [client.cc の capability の登録](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/plugin/x/src/client.cc#L202-L218)
- MySQL 8.4 の X Plugin が登録するメカニズムは `MYSQL41`・`PLAIN`・`SHA256_MEMORY` の 3 種類で、`PLAIN` は安全な接続 (TLS または Unix ソケット) でのみ使える
  - [authentication_container.cc のメカニズム登録](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/plugin/x/src/server/authentication_container.cc#L37-L46)
  - [get_auth_handler / get_authentication_mechanisms](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/plugin/x/src/server/authentication_container.cc#L49-L80)
  - [connection_type.cc の is_secure_type](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/plugin/x/src/io/connection_type.cc#L58-L66)
- 例: `MYSQL41` はチャレンジレスポンス方式で、サーバーが `AuthenticateContinue` で送る 20 バイトの salt とパスワードから計算したレスポンスを返す
  - [auth_challenge_response.h の doc コメント](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/plugin/x/src/auth_challenge_response.h#L55-L60)
  - [challenge_response_verification.cc の generate_salt](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/plugin/x/src/challenge_response_verification.cc#L41-L45)
- `namespace` には `"sql"` (SQL ステートメントの実行) のほかに `"mysqlx"` (管理コマンドの実行) がある
  - [admin_cmd_handler.cc のコマンド表](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/plugin/x/src/admin_cmd_handler.cc#L96-L115)
- `catalog` は MySQL にカタログの概念がないため意味を持たず、MySQL は固定値 `"def"` を入れて送る (`compact_metadata` でない場合)
  - [streaming_command_delegate.cc の field_metadata](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/plugin/x/src/streaming_command_delegate.cc#L309-L313)

### [communication_flow.md](../communication_flow.md) の「カラム定義の値」と「実行ステータスの Notice の値」より

- カラムの型から `type`、`length`、`collation`、`fractional_digits`、`flags` を決める
  - [streaming_command_delegate.cc の field_metadata](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/plugin/x/src/streaming_command_delegate.cc#L140)
  - 整数は `SINT` と `length`: [整数の分岐](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/plugin/x/src/streaming_command_delegate.cc#L169)
  - 文字列は `BYTES` と `length` と `collation`: [VARCHAR の分岐](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/plugin/x/src/streaming_command_delegate.cc#L228)
  - 浮動小数点数は `DOUBLE` と `fractional_digits`: [DOUBLE の分岐](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/plugin/x/src/streaming_command_delegate.cc#L193)
  - 共通のビット: [NOT_NULL から AUTO_INCREMENT](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/plugin/x/src/streaming_command_delegate.cc#L149)、[ビットの値](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/plugin/x/src/ngs/protocol/protocol_const.h#L35)
  - `catalog` と名前: [set_non_compact_data の呼び出し](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/plugin/x/src/streaming_command_delegate.cc#L309)
- `INT` の `length` は 11: [field.h の Field_long::max_display_length](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/field.h#L2382)、[MY_INT32_NUM_DECIMAL_DIGITS](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/include/my_inttypes.h#L100)
- `VARCHAR(n)` の `length` は文字数 × 文字セットの 1 文字の最大バイト数: [create_field.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/create_field.cc#L718)
  - utf8mb4_0900_ai_ci の 1 文字の最大バイト数は 4: [ctype-uca.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/strings/ctype-uca.cc#L9634)
- `VARBINARY` も `VARCHAR` の分岐で `BYTES` を返し、`length` は binary の 1 文字 1 バイトで n になる: [VARCHAR の分岐](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/plugin/x/src/streaming_command_delegate.cc#L228-L234)
- binary の値の文字セットはいつも有効とみなし、値の番号をそのまま入れる: [is_value_charset_valid](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/plugin/x/src/streaming_command_delegate.cc#L57-L62)
- `VARBINARY` の値も文字列と同じ既定の分岐で送り、末尾に `0x00` を足す: [get_string の既定の分岐](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/plugin/x/src/streaming_command_delegate.cc#L493-L497)、[field_string](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/plugin/x/protocol/encoders/encoding_xrow.h#L157-L164)
- binary の番号は 63: [ctype-bin.cc の my_charset_bin](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/strings/ctype-bin.cc#L509-L515)
- `content_type` を入れるのは JSON、GEOMETRY、日付と日時だけ: [set_content_type の分岐](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/plugin/x/src/streaming_command_delegate.cc#L236-L280)
- utf8mb4_0900_ai_ci の番号は 255: [ctype-uca.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/strings/ctype-uca.cc#L9611)
- `collation` は結果の文字セットの番号を入れる: [get_valid_charset_collation](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/plugin/x/src/streaming_command_delegate.cc#L64)
- `UNIQUE_KEY` は主キー以外のユニークインデックスの唯一のカラム、`MULTIPLE_KEY` はそれ以外のインデックスの先頭のカラムに立つ
  - [table.cc の setup_key_part_field](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/table.cc#L746)
  - `PRIMARY_KEY` は主キーのカラムに立つ: [table.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/table.cc#L2152)
- 実行ステータスの Notice は `ROWS_AFFECTED`、0 より大きいときの `GENERATED_INSERT_ID`、メッセージがあるときの `PRODUCED_MESSAGE` の順
  - [custom_command_delegates.cc の Stmt_command_delegate::try_send_notices](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/plugin/x/src/custom_command_delegates.cc#L113)
  - 値の型 (`V_UINT`、`V_STRING`) とスコープ `LOCAL`: [encoding_xmessages.h の encode_notice_generated_insert_id](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/plugin/x/protocol/encoders/encoding_xmessages.h#L239)、[encode_notice_text_message](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/plugin/x/protocol/encoders/encoding_xmessages.h#L264)
- Last Insert ID は、最初に採番した値、なければ最後に挿入した行の `AUTO_INCREMENT` のカラムの値
  - [sql_insert.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_insert.cc#L749)
- 2 つ以上の値の並びの `INSERT` のメッセージ: [sql_insert.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_insert.cc#L789)、[ER_INSERT_INFO](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/share/messages_to_clients.txt#L2233)
- `UPDATE` のメッセージ: [sql_update.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_update.cc#L1164)、[ER_UPDATE_INFO](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/share/messages_to_clients.txt#L3136)
- 実測 (MySQL 8.0.42、classic protocol の `mysql --column-type-info`): `INT` のカラムの長さ 11、`VARCHAR(10)` のカラムの長さ 40 と照合順序 255、主キーと `AUTO_INCREMENT` のフラグを確かめた
```
