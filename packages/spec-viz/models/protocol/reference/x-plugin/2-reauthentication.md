---
from:
  - 001_protocol/reference/x_plugin_behavior.md#capability の実測値
---

| 接続の状態                              | メッセージ                                                          | 応答                                                                             | ソース                                                                                    |
| --------------------------------------- | ------------------------------------------------------------------- | -------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------- |
| 再認証待ち<br/>(`Session.Close` のあと) | `AuthenticateStart` /<br/>`AuthenticateContinue`                    | 受け付ける                                                                       | session.cc の handle_auth_message<br/>(`plugin/x/src/session.cc:141-202`)                 |
| 再認証待ち<br/>(`Session.Close` のあと) | ほかのメッセージ<br/>(`Connection.Close` も含む)                    | FATAL の `Error`<br/>(code 5000 "Invalid message") が返り、<br/>接続が切断される | session.cc の handle_auth_message<br/>(`plugin/x/src/session.cc:141-202`)                 |
| 初回の認証前<br/>(接続直後)             | `Connection.Close`                                                  | `Ok` ("bye!") が返り、<br/>正常に閉じる                                          | client.cc の handle_message<br/>(初回認証前の処理)<br/>(`plugin/x/src/client.cc:264-337`) |
| 再認証待ち<br/>(`Session.Close` のあと) | `session_connect_attrs` capability<br/>だけを含む `CapabilitiesSet` | 例外として受け付ける                                                             | client.cc の handle_session_connect_attr_set<br/>(`plugin/x/src/client.cc:244-262`)       |
| 再認証待ち<br/>(`Session.Close` のあと) | ほかの capability を含む<br/>`CapabilitiesSet`                      | FATAL の `Error` が返る                                                          | client.cc の handle_session_connect_attr_set<br/>(`plugin/x/src/client.cc:244-262`)       |
