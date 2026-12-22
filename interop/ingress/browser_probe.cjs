const { chromium } = require(process.env.PLAYWRIGHT_MODULE || "playwright");
const fs = require("node:fs");
const path = require("node:path");
const { execFileSync } = require("node:child_process");

async function main() {
  const url = process.argv[2];
  const executablePath = process.env.CHROMIUM_PATH;
  const wasmPath = process.env.WASM_PATH;
  if (!url || !executablePath) {
    throw new Error("usage: set PLAYWRIGHT_MODULE and CHROMIUM_PATH, then pass https://127.0.0.1:PORT/ws");
  }

  const pin = process.env.WIRE_TEST_SPKI;
  const args = ["--enable-features=WebSocketOverHttp2"];
  if (pin) args.push("--ignore-certificate-errors-spki-list=" + pin);
  if (process.env.WIRE_PROBE_CHROME_ARGS) args.push(...process.env.WIRE_PROBE_CHROME_ARGS.split(" "));
  // Chromium on Linux keeps its certificate store under $HOME. A shared store
  // changes when other browsers run, which closes HTTP/2 sessions with
  // ERR_CERT_VERIFIER_CHANGED. A per-run HOME isolates this browser.
  const env = { ...process.env };
  if (process.env.WIRE_PROBE_HOME) env.HOME = process.env.WIRE_PROBE_HOME;
  const browser = await chromium.launch({
    executablePath,
    headless: true,
    args,
    env,
  });
  try {
    const context = await browser.newContext({ ignoreHTTPSErrors: !pin });
    const page = await context.newPage();
    page.on("console", (message) => console.log(`BROWSER console ${message.type()}: ${message.text()}`));
    page.on("websocket", (socket) => {
      console.log(`BROWSER websocket url=${socket.url()}`);
      for (const event of ["framesent", "framereceived"]) {
        socket.on(event, ({payload}) => console.log("BROWSER", event, "bytes", Buffer.byteLength(payload)));
      }
      socket.on("socketerror", (error) => console.log(`BROWSER socketerror=${error}`));
    });
    const target = new URL("/", url);
    target.hash = process.env.WIRE_PROBE_HASH || "";
    // Chromium reloads its certificate verifier shortly after launch. Sessions
    // opened before that reload are closed, so give the reload time to finish.
    await new Promise((resolve) => setTimeout(resolve, Number(process.env.WIRE_PROBE_SETTLE_MS || 0)));
    await page.goto(target.href);
    let result;
    if (wasmPath) {
      const goroot = execFileSync("go", ["env", "GOROOT"], { encoding: "utf8" }).trim();
      const wasmExecPath = path.join(goroot, "lib", "wasm", "wasm_exec.js");
      await page.addScriptTag({ content: fs.readFileSync(wasmExecPath, "utf8") });
      const wasmBase64 = fs.readFileSync(wasmPath).toString("base64");
      await page.evaluate(async (encoded) => {
        const bytes = Uint8Array.from(atob(encoded), (char) => char.charCodeAt(0));
        const go = new Go();
        const { instance } = await WebAssembly.instantiate(bytes, go.importObject);
        void go.run(instance);
      }, wasmBase64);
      await page.waitForFunction(() => document.documentElement.dataset.outcome === "ok" || document.documentElement.dataset.outcome === "error", null, { timeout: Number(process.env.WIRE_PROBE_TIMEOUT_MS || 12000) });
      result = await page.evaluate(() => ({
        outcome: document.documentElement.dataset.outcome,
        response: document.documentElement.dataset.result,
      }));
    } else {
      result = await page.evaluate((wsURL) => new Promise((resolve) => {
        const socket = new WebSocket(wsURL, "probe.v1");
        const messages = [];
        const timer = setTimeout(() => resolve({ outcome: "timeout", messages }), 5000);
        socket.addEventListener("open", () => {
          console.log("WebSocket open");
          socket.send("browser-ping");
        });
        socket.addEventListener("message", (event) => {
          messages.push(String(event.data));
          if (messages.includes("browser-ping")) {
            clearTimeout(timer);
            socket.close(1000, "probe complete");
            resolve({ outcome: "echoed", messages });
          }
        });
        socket.addEventListener("error", () => {
          clearTimeout(timer);
          resolve({ outcome: "error", messages });
        });
        socket.addEventListener("close", (event) => console.log(`WebSocket close code=${event.code} reason=${event.reason}`));
      }), url);
    }
    console.log(`BROWSER result=${JSON.stringify(result)}`);
    await context.close();
    if (result.outcome !== (wasmPath ? "ok" : "echoed")) process.exitCode = 2;
    if (!wasmPath && result.messages?.[0] !== "backend-accepted") process.exitCode = 2;
  } finally {
    await browser.close();
  }
}

main().catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
