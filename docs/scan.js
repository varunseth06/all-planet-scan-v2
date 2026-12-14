"use strict";
const $ = id => document.getElementById(id);
const form = $("scanner");
const chart = $("chart");
const ctx = chart.getContext("2d");
const labels = {
  rule: "Download rule-analysis CSV",
  matrix: "Download full matrix SOXX 12:00 CSV",
  intraday: "Download intraday event-reaction CSV",
};
let historyRows = [], visible = [], worker, timer, started, fraction, url;

function draw(selected) {
  if (!visible.length) return;
  const width = chart.clientWidth, height = chart.clientHeight;
  const ratio = window.devicePixelRatio || 1;
  chart.width = width * ratio;
  chart.height = height * ratio;
  ctx.scale(ratio, ratio);
  const prices = visible.map(row => row[1]);
  const min = Math.min(...prices), max = Math.max(...prices);
  const index = selected ?? prices.length - 1;
  $("quote").textContent = visible[index][0] + "  ·  $" + prices[index].toFixed(2);
  const x = i => prices.length === 1 ? (width - 68) / 2 : 1 + (width - 68) * i / (prices.length - 1);
  const y = p => min === max ? height / 2 : 15 + (max - p) / (max - min) * (height - 30);
  ctx.font = "12px system-ui";
  ctx.textAlign = "right";
  for (const price of min === max ? [min] : [min,(min+max)/2,max]) {
    ctx.fillStyle = "#637383";
    ctx.fillText(price.toFixed(2), width - 1, y(price) + 4);
    ctx.fillStyle = "#e7ecef";
    ctx.fillRect(0, y(price), width - 62, 1);
  }
  ctx.strokeStyle = "#008268";
  ctx.lineWidth = 2;
  ctx.lineJoin = "round";
  ctx.beginPath();
  prices.forEach((price, i) => ctx.lineTo(x(i), y(price)));
  ctx.stroke();
  ctx.lineTo(x(prices.length - 1), height - 4);
  ctx.lineTo(x(0), height - 4);
  ctx.fillStyle = "rgba(11,156,123,.07)";
  ctx.fill();
  if (selected !== undefined) {
    ctx.fillStyle = "#90a9a1";
    ctx.fillRect(x(index), 5, 1, height - 10);
  }
  ctx.beginPath();
  ctx.arc(x(index), y(prices[index]), 4, 0, 2 * Math.PI);
  ctx.fillStyle = "#008268";
  ctx.fill();
}

chart.onpointermove = e => {
  const pct = Math.max(0, Math.min(1, e.offsetX / (chart.clientWidth - 68)));
  draw(Math.round(pct * (visible.length - 1)));
};
chart.onpointerleave = () => draw();
new ResizeObserver(() => draw()).observe(chart);

function refreshRange() {
  const start = $("start"), end = $("end");
  const days = (end.valueAsNumber - start.valueAsNumber) / 86400000 + 1;
  const intraday = form.elements.mode.value === "intraday";
  const limit = intraday ? 31 : 366;
  $("fileRow").hidden = !intraday;
  $("file").required = intraday;
  $("file").disabled = !intraday;
  const invalid = days <= 0 || days > limit;
  end.setCustomValidity(invalid ? "Select a range of 1 to " + limit + " days." : "");
  $("span").textContent = invalid ? "Select 1–" + limit + " days" : days ? days + (days === 1 ? " day" : " days") : "";
  visible = historyRows.filter(([d]) => d >= start.value && d <= end.value);
  chart.hidden = visible.length === 0;
  $("quote").textContent = visible.length ? "" : "No daily prices in range";
  draw();
}
fetch("./close.json").then(r => r.json()).then(rows => {
  historyRows = rows;
  refreshRange();
}).catch(() => { $("history").hidden = true; });
refreshRange();

function clearResult() {
  $("result").hidden = true;
  $("notice").hidden = true;
  $("table").replaceChildren();
  $("download").removeAttribute("href");
  if (url) URL.revokeObjectURL(url);
  url = null;
}
form.oninput = () => { clearResult(); refreshRange(); };

function stop(message) {
  worker?.terminate();
  worker = null;
  clearInterval(timer);
  $("settings").disabled = false;
  $("run").hidden = false;
  $("cancel").hidden = $("progress").hidden = true;
  if (message) {
    $("notice").textContent = message;
    $("notice").hidden = false;
  }
}
$("cancel").onclick = () => stop("Scan cancelled.");

function tick() {
  const elapsed = (performance.now() - started) / 1000;
  const eta = fraction > 0.01 && fraction < 1 ? " · ~" + Math.ceil(elapsed * (1 - fraction) / fraction) + "s left" : "";
  $("elapsed").textContent = Math.floor(elapsed) + "s elapsed" + eta;
}
function showDownload(data, mode) {
  stop();
  const file = new Blob([data.csv], {type: "text/csv;charset=utf-8"});
  url = URL.createObjectURL(file);
  $("download").href = url;
  $("download").download = data.filename;
  $("downloadLabel").textContent = labels[mode];
  $("stats").textContent = [data.count.toLocaleString() + " rows", data.columns.toLocaleString() + " columns",
    (file.size / 1048576).toFixed(2) + " MB"].join(" · ");
  $("preview").textContent = "Preview · first " + data.preview.length + " rows and " + data.header.length + " columns";
  const table = $("table");
  const head = table.createTHead().insertRow();
  for (const field of data.header) head.appendChild(document.createElement("th")).textContent = field;
  const body = table.createTBody();
  for (const row of data.preview) {
    const tr = body.insertRow();
    for (const cell of row) tr.insertCell().textContent = cell;
  }
  $("result").hidden = false;
  $("result").scrollIntoView({block:"nearest"});
}

form.onsubmit = event => {
  event.preventDefault();
  if (worker) return;
  clearResult();
  const mode = form.elements.mode.value;
  const upload = mode === "intraday" ? $("file").files[0] : null;
  if (upload && (!upload.size || upload.size > 25 * 1024 * 1024)) return stop("Select a nonempty CSV up to 25 MB.");
  try {
    worker = new Worker("./worker.js");
    started = performance.now();
    fraction = 0;
    $("stage").textContent = "Starting scanner";
    $("bar").removeAttribute("value");
    $("detail").textContent = "Loading the local runtime";
    $("percent").textContent = "";
    $("settings").disabled = $("run").hidden = true;
    $("cancel").hidden = $("progress").hidden = false;
    $("progress").scrollIntoView({block:"nearest"});
    tick();
    timer = setInterval(tick, 1000);
    worker.onerror = event => stop(event.message || "Could not start the scanner. Reload this page and try again.");
    worker.onmessage = ({data}) => {
      if (data.type === "error") return stop(data.message);
      if (data.type === "complete") return showDownload(data, mode);
      if (data.type === "loading") {
        $("stage").textContent = data.message;
        return;
      }
      fraction = data.progress;
      $("bar").value = fraction;
      $("stage").textContent = data.stage_index + "/" + data.stage_total + " · " + data.stage_name;
      $("detail").textContent = data.detail || data.message;
      $("percent").textContent = (100 * fraction).toFixed(1) + "%";
      tick();
    };
    worker.postMessage({start: $("start").value, end: $("end").value, mode, upload});
  } catch (error) { stop(error.message); }
};
