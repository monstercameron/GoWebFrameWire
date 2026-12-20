const { chromium } = require(process.env.PLAYWRIGHT_MODULE || "playwright");

async function main() {
  const url = process.argv[2];
  const executablePath = process.env.CHROMIUM_PATH;
  if (!url || !executablePath) {
    throw new Error("usage: set PLAYWRIGHT_MODULE and CHROMIUM_PATH, then pass https://127.0.0.1:PORT/ws");
  }

  const browser = await chromium.launch({
    executablePath,
    headless: true,
    args: ["--enable-features=WebSocketOverHttp2"],
  });
  try {
    const context = await browser.newContext({ ignoreHTTPSErrors: true });
    const page = await context.newPage();
    page.on("console", (message) => console.log(`BROWSER console ${message.type()}: ${message.text()}`));
    page.on("websocket", (socket) => {
      console.log(`BROWSER websocket url=${socket.url()}`);
      socket.on("framesent", (event) => console.log(`BROWSER sent opcode=${event.opcode} payload=${event.payload}`));
      socket.on("framereceived", (event) => console.log(`BROWSER received opcode=${event.opcode} payload=${event.payload}`));
      socket.on("socketerror", (error) => console.log(`BROWSER socketerror=${error}`));
    });
    await page.goto(new URL("/", url).href);
    const result = await page.evaluate((wsURL) => new Promise((resolve) => {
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
    console.log(`BROWSER result=${JSON.stringify(result)}`);
    await context.close();
    if (result.outcome !== "echoed") process.exitCode = 2;
  } finally {
    await browser.close();
  }
}

main().catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
