// Usage: node scripts/shot.ts <hash> <out.png> [width] [height] [full]
// Opens a page of the dev server, saves a screenshot, and prints the errors of the page.
import { chromium } from "playwright";

const [hash = "#/", out = "shot.png", width = "1440", height = "900", full = ""] = process.argv.slice(2);
const browser = await chromium.launch({ channel: "chrome" });
const page = await browser.newPage({ viewport: { width: Number(width), height: Number(height) } });
const errors: string[] = [];
page.on("pageerror", (error) =>
  errors.push(`pageerror: ${(error.stack ?? error.message).split("\n").slice(0, 4).join(" | ")}`),
);
page.on("console", (message) => {
  if (message.type() === "error") errors.push(`console: ${message.text()}`);
});
await page.goto(`http://localhost:5310/${hash}`);
await page.waitForTimeout(3500);
await page.screenshot({ path: out, fullPage: full === "full" });
console.log(errors.filter((error) => !error.includes("favicon")).join("\n") || "no errors");
await browser.close();
