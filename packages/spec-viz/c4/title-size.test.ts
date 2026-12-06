import { describe, expect, it } from "vite-plus/test";
import { titleSize } from "./title-size.ts";

describe("titleSize", () => {
  it("一番小さい大きさの 2 行に収まる名前には、一番小さい大きさを返す", () => {
    // WHEN
    // THEN
    expect(titleSize("コネクションハンドラー")).toBe("xsmall");
    expect(titleSize("ACL")).toBe("xsmall");
  });

  it("一番小さい大きさの 2 行に収まらない名前には、次の大きさを返す", () => {
    // WHEN
    // THEN
    expect(titleSize("クライアント (MySQL Shell など)")).toBe("small");
  });

  it("ほかの大きさの 2 行に収まらない名前には、一番大きい大きさを返す", () => {
    // WHEN
    // THEN
    expect(titleSize("SHA256 パスワードキャッシュ (認証の構成要素)")).toBe("medium");
    expect(titleSize("アカウント管理ステートメントと GRANT / REVOKE の SQL コマンドの実行")).toBe("medium");
  });
});
