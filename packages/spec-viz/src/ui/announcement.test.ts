import { describe, expect, it } from "vite-plus/test";
import type { UiTexts } from "../../site/ui-texts.ts";
import { announcement } from "./announcement.ts";

const announce: UiTexts["announce"] = {
  vertex: "{status}: {label}",
  message: "{status}: {from} to {to}: {text}",
  note: "{status} (note over {over})",
};

describe("announcement", () => {
  it("reads where the playback stands, then what it shows there", () => {
    // WHEN
    const result = [
      announcement(announce, "Message 2", {
        template: "message",
        values: { from: "クライアント", to: "サーバー", text: "CapabilitiesGet" },
      }),
      announcement(announce, "認証を始める", { template: "note", values: { over: "サーバー" } }),
    ];

    // THEN
    expect(result).toEqual([
      "Message 2: クライアント to サーバー: CapabilitiesGet",
      "認証を始める (note over サーバー)",
    ]);
  });

  it("reads where the playback stands only, when it shows nothing or has not started", () => {
    // WHEN
    const result = [
      announcement(announce, "Choose where to start"),
      announcement(announce, "", { template: "vertex", values: { label: "受け取る" } }),
    ];

    // THEN
    expect(result).toEqual(["Choose where to start", ""]);
  });
});
