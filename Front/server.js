const http = require("http");
const fs = require("fs");
const path = require("path");

const PORT = Number(process.env.PORT || 3000);
const API_CENTRAL_URL = (process.env.API_CENTRAL_URL || "http://localhost:8081").replace(/\/+$/, "");
const PUBLIC_DIR = path.join(__dirname, "public");

async function fetchJsonOrNull(url) {
  try {
    const res = await fetch(url, {
      headers: { Accept: "application/json" },
      signal: AbortSignal.timeout(4000)
    });
    if (!res.ok) {
      return { error: `HTTP ${res.status} en ${url}`, data: null };
    }
    const text = await res.text();
    if (!text || !text.trim()) {
      return { error: `Respuesta vacía en ${url}`, data: null };
    }
    const data = JSON.parse(text);
    return { error: null, data };
  } catch (err) {
    return { error: `${url}: ${err.message}`, data: null };
  }
}

async function obtenerEstadoPanel() {
  const [wsRes, riegosRes, operariosRes, eventosRes, estadoRes] = await Promise.all([
    fetchJsonOrNull(`${API_CENTRAL_URL}/ws`),
    fetchJsonOrNull(`${API_CENTRAL_URL}/riegos`),
    fetchJsonOrNull(`${API_CENTRAL_URL}/operarios`),
    fetchJsonOrNull(`${API_CENTRAL_URL}/eventos?limit=50`),
    fetchJsonOrNull(`${API_CENTRAL_URL}/estado`)
  ]);

  const errores = [
    wsRes.error,
    riegosRes.error,
    operariosRes.error,
    eventosRes.error,
    estadoRes.error
  ].filter(Boolean);

  const estadoCentral = (estadoRes.data && typeof estadoRes.data === "object")
    ? estadoRes.data
    : { central_disponible: false, ultima_actualizacion: null };

  return {
    apiUrl: API_CENTRAL_URL,
    timestamp: new Date().toISOString(),
    apiOnline: !(wsRes.error && riegosRes.error && operariosRes.error && eventosRes.error && estadoRes.error),
    centralDisponible: estadoCentral.central_disponible !== false && !estadoRes.error,
    ultimaActualizacionCentral: estadoCentral.ultima_actualizacion || null,
    errores,
    estaciones: Array.isArray(wsRes.data) ? wsRes.data : [],
    riegos: Array.isArray(riegosRes.data) ? riegosRes.data : [],
    operarios: Array.isArray(operariosRes.data) ? operariosRes.data : [],
    eventos: Array.isArray(eventosRes.data) ? eventosRes.data : []
  };
}

async function proxyAccion(req, res, targetPath) {
  let rawBody = "";
  req.on("data", chunk => { rawBody += chunk.toString("utf8"); });
  req.on("end", async () => {
    try {
      const upstream = await fetch(`${API_CENTRAL_URL}${targetPath}`, {
        method: "POST",
        headers: {
          "Content-Type": "application/json",
          Accept: "application/json"
        },
        body: rawBody || "{}",
        signal: AbortSignal.timeout(5000)
      });
      const text = await upstream.text();
      res.writeHead(upstream.status, {
        "Content-Type": "application/json; charset=utf-8",
        "Cache-Control": "no-store"
      });
      res.end(text || JSON.stringify({
        error: `HTTP ${upstream.status}`,
        mensaje: "API_Central no expone aún esta acción o devolvió respuesta vacía"
      }));
    } catch (err) {
      res.writeHead(502, {
        "Content-Type": "application/json; charset=utf-8",
        "Cache-Control": "no-store"
      });
      res.end(JSON.stringify({
        error: "API_CENTRAL_NO_DISPONIBLE",
        mensaje: `No se pudo contactar con API_Central: ${err.message}`
      }));
    }
  });
}

function servirArchivo(res, filePath, contentType) {
  fs.readFile(filePath, (err, content) => {
    if (err) {
      res.writeHead(404, { "Content-Type": "text/plain; charset=utf-8" });
      res.end("No encontrado");
      return;
    }
    res.writeHead(200, {
      "Content-Type": contentType,
      "Cache-Control": "no-store"
    });
    res.end(content);
  });
}

const server = http.createServer(async (req, res) => {
  const urlPath = (req.url || "/").split("?")[0];

  if (urlPath === "/api/panel" && req.method === "GET") {
    const payload = await obtenerEstadoPanel();
    res.writeHead(200, {
      "Content-Type": "application/json; charset=utf-8",
      "Cache-Control": "no-store"
    });
    res.end(JSON.stringify(payload));
    return;
  }

  const matchAccion = urlPath.match(/^\/api\/ws\/([^/]+)\/(bloquear|activar|revocar-clave)$/);
  if (matchAccion && req.method === "POST") {
    const wsId = encodeURIComponent(decodeURIComponent(matchAccion[1]));
    const accion = matchAccion[2];
    await proxyAccion(req, res, `/ws/${wsId}/${accion}`);
    return;
  }

  if (urlPath === "/" || urlPath === "/index.html") {
    servirArchivo(res, path.join(PUBLIC_DIR, "index.html"), "text/html; charset=utf-8");
    return;
  }

  res.writeHead(404, { "Content-Type": "text/plain; charset=utf-8" });
  res.end("No encontrado");
});

server.listen(PORT, () => {
  console.log(`[FRONT] Escuchando en http://0.0.0.0:${PORT} -> API_CENTRAL_URL=${API_CENTRAL_URL}`);
});