// Chromium DevTools pipe driver. Each line is a JS expression or a viewport size.
const { spawn } = require("node:child_process");
const { createInterface } = require("node:readline");
const [chrome, profile, url] = process.argv.slice(2);
const browser = spawn(chrome, ["--headless", "--no-sandbox", "--disable-gpu",
  "--disable-dev-shm-usage", "--disable-background-networking", "--remote-debugging-pipe",
  "--user-data-dir=" + profile], { stdio: ["ignore", "ignore", "inherit", "pipe", "pipe"] });
const pending = new Map();
let sequence = 0, sessionId, buffer = "";
function call(method, params = {}) {
  const id = ++sequence;
  return new Promise((resolve, reject) => {
    pending.set(id, { resolve, reject });
    browser.stdio[3].write(JSON.stringify({ id, method, params, sessionId }) + "\0");
  });
}
browser.stdio[4].setEncoding("utf8").on("data", data => {
  buffer += data;
  let end;
  while ((end = buffer.indexOf("\0")) !== -1) {
    const msg = JSON.parse(buffer.slice(0, end));
    buffer = buffer.slice(end + 1);
    const job = pending.get(msg.id);
    if (!job) continue;
    pending.delete(msg.id);
    if (msg.error) job.reject(new Error(JSON.stringify(msg.error)));
    else job.resolve(msg.result);
  }
});
browser.on("exit", code => process.exit(code || 0));
(async () => {
  const { targetId } = await call("Target.createTarget", { url: "about:blank" });
  ({ sessionId } = await call("Target.attachToTarget", { targetId, flatten: true }));
  await call("Page.navigate", { url });
  console.log("ready");
  for await (const line of createInterface({ input: process.stdin })) {
    try {
      const request = JSON.parse(line);
      if (typeof request !== "string") {
        await call("Emulation.setDeviceMetricsOverride", {
          width: request.width, height: request.height, deviceScaleFactor: 1, mobile: false,
        });
        console.log(JSON.stringify({ value: null }));
        continue;
      }
      const { result, exceptionDetails } = await call("Runtime.evaluate", {
        expression: request, awaitPromise: true, returnByValue: true,
      });
      if (exceptionDetails) throw Error(exceptionDetails.exception?.description || exceptionDetails.text);
      console.log(JSON.stringify({ value: result.value ?? null }));
    } catch (error) {
      console.log(JSON.stringify({ error: error.message }));
    }
  }
  await call("Browser.close");
})().catch(err => { console.error(err); browser.kill(); });
