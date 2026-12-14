// One fresh worker per scan. Termination releases the virtual filesystem and Python heap.
const vendor = new URL("./vendor/", self.location.href).href;
const wheel = "pyswisseph-2.10.3.2-cp312-cp312-pyodide_2024_0_wasm32.whl";
const loading = message => self.postMessage({type: "loading", message});

self.onmessage = async ({data}) => {
  try {
    loading("Starting Python");
    importScripts(vendor + "pyodide.js");
    const py = await loadPyodide({indexURL: vendor});
    loading("Loading Swiss Ephemeris and market data");
    await py.loadPackage(["pandas", "tzdata", vendor + wheel], {
      errorCallback: message => { throw new Error(message); },
    });
    const archive = await fetch("./engine.zip");
    if (!archive.ok) throw new Error("Could not load the scanner. Refresh and try again.");
    py.unpackArchive(await archive.arrayBuffer(), "zip");
    let upload = "";
    if (data.upload) {
      py.FS.mkdir("uploads");
      upload = "uploads/" + data.upload.name.replace(/[^a-zA-Z0-9_.-]/g, "_").slice(-120);
      py.FS.writeFile(upload, new Uint8Array(await data.upload.arrayBuffer()));
    }
    loading("Preparing scan");
    const scan = py.pyimport("browser_scan").scan;
    const report = update => self.postMessage({type: "progress", ...JSON.parse(update)});
    const result = JSON.parse(scan(data.start, data.end, data.mode, upload, report));
    const csv = py.FS.readFile(result.path);
    self.postMessage({type: "complete", ...result, csv}, [csv.buffer]);
  } catch (error) {
    console.error(error);
    const lastLine = String(error.message).trim().split("\n").pop();
    self.postMessage({type: "error", message: lastLine || "Scan failed. Please retry."});
  }
};
