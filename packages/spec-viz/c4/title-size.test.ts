import { describe, expect, it } from "vite-plus/test";
import { titleSize } from "./title-size.ts";

describe("titleSize", () => {
  it("returns the smallest size for a name that fits in two lines of it", () => {
    // WHEN
    // THEN
    expect(titleSize("コネクションハンドラー")).toBe("xsmall");
    expect(titleSize("ACL")).toBe("xsmall");
  });

  it("returns the next size for a name that does not fit in two lines of the smallest size", () => {
    // WHEN
    // THEN
    expect(titleSize("クライアント (MySQL Shell など)")).toBe("small");
  });

  it("returns the largest size for a name that does not fit in two lines of the other sizes", () => {
    // WHEN
    // THEN
    expect(titleSize("SHA256 パスワードキャッシュ (認証の構成要素)")).toBe("medium");
    expect(titleSize("アカウント管理ステートメントと GRANT / REVOKE の SQL コマンドの実行")).toBe("medium");
  });
});
