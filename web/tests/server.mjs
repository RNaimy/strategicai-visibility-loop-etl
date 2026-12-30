import { createServer } from "node:http";
import { readFileSync } from "node:fs";
export async function serve() {
  const html = readFileSync("dist/index.html");
  const server = createServer((req, res) => {
    if (req.url !== "/") {
      res.writeHead(404);
      res.end();
      return;
    }
    res.setHeader("content-type", "text/html; charset=utf-8");
    res.end(html);
  });
  await new Promise((resolve, reject) =>
    server.once("error", reject).listen(0, "127.0.0.1", resolve),
  );
  return {
    url: "http://127.0.0.1:" + server.address().port + "/",
    close: () => server.close(),
  };
}
