import { build } from "esbuild";
import {
  readFileSync as read,
  mkdirSync,
  writeFileSync,
  readdirSync,
} from "node:fs";
import { createHash } from "node:crypto";
const data = (file, type) =>
  "data:" + type + ";base64," + read(file).toString("base64");
const licenses = [
  "@fontsource-variable/inter",
  "lucide",
  "papaparse",
  "saxen",
  "fflate",
  "read-excel-file",
  "unzipper-esm",
  "worker-f",
]
  .map((n) => {
    const dir = "node_modules/" + n + "/";
    const file = readdirSync(dir).find((f) => /^licen[cs]e/i.test(f));
    return (
      n +
      "\n" +
      (file
        ? read(dir + file, "utf8")
        : JSON.parse(read(dir + "package.json")).license)
    );
  })
  .join("\n\n");
const bundle = async (name, define = {}) =>
  (
    await build({
      entryPoints: ["src/" + name + ".ts"],
      define,
      write: false,
      bundle: true,
      format: "iife",
      minify: true,
      target: "es2022",
      legalComments: "none",
    })
  ).outputFiles[0].text;
const worker = await bundle("worker");
const script = await bundle("app", {
  WORKER: JSON.stringify(worker),
  LOGO: JSON.stringify(data("sal.png", "image/png")),
  LICENSES: JSON.stringify(licenses),
});
const hash = createHash("sha256").update(script).digest("base64");
const css = read("src/style.css", "utf8").replace(
  "INTER_FONT",
  data(
    "node_modules/@fontsource-variable/inter/files/inter-latin-wght-normal.woff2",
    "font/woff2",
  ),
);
const html = read("src/index.html", "utf8")
  .replace("HASH", hash)
  .replace("STYLE", () => css)
  .replace("APP_SCRIPT", () => script);
mkdirSync("dist", { recursive: true });
writeFileSync("dist/index.html", html);
console.log("Offline production build", Buffer.byteLength(html), "bytes");
