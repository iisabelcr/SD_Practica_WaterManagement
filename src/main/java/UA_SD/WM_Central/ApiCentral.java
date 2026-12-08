package UA_SD.WM_Central;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

public class ApiCentral {
    private final WM_Central central;
    private final HttpServer server;
    public ApiCentral(WM_Central central, int puerto) throws IOException {
        this.central = central;
        this.server = HttpServer.create(new InetSocketAddress(puerto), 0);
        server.createContext("/ws", ex -> proteger(ex, this::manejarWS));
        //server.createContext("/operarios", ex -> proteger(ex, this::manejarOperarios));
        //server.createContext("/riegos", ex -> proteger(ex, this::manejarRiegos));
        //server.createContext("/eventos", ex -> proteger(ex, this::manejarEventos));
        server.setExecutor(Executors.newFixedThreadPool(4));
    }
    public void iniciar() {
        server.start();
        System.out.println("[API_Central] escuchando en el puerto " + server.getAddress().getPort());
    }
    private interface Manejador {
        void atender(HttpExchange ex) throws Exception;
    }

    private void proteger(HttpExchange ex, Manejador m) throws IOException {
        try {
            m.atender(ex);
        } catch (Exception e) {
            System.err.println("[WEB] Error: " + e);
            enviar(ex, 200, "application/json", "{\"ok\":false,\"error\":\"Error interno\"}");
        } finally {
            ex.close();
        }
    }
    private static void enviar(HttpExchange ex, int codigo, String tipo, String cuerpo) throws IOException {
        byte[] datos = cuerpo.getBytes(StandardCharsets.UTF_8);
        ex.getResponseHeaders().set("Content-Type", tipo);
        ex.getResponseHeaders().set("Cache-Control", "no-store");
        ex.getResponseHeaders().set("Access-Control-Allow-Origin", "*");
        ex.getResponseHeaders().set("Content-Type", "application/json");
        ex.sendResponseHeaders(codigo, datos.length);
        try (OutputStream os = ex.getResponseBody()) {
            os.write(datos);
        }
    }
    private static String js(String s) {
        if (s == null) return "null";
        StringBuilder sb = new StringBuilder("\"");
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            switch (c) {
                case '"': sb.append("\\\""); break;
                case '\\': sb.append("\\\\"); break;
                case '\n': sb.append("\\n"); break;
                case '\r': sb.append("\\r"); break;
                case '\t': sb.append("\\t"); break;
                default:
                    if (c < 0x20) sb.append(String.format("\\u%04x", (int) c));
                    else sb.append(c);
            }
        }
        return sb.append('"').toString();
    }
    private static void error(HttpExchange ex, int codigo, String nombrerror, String cuerpoerror) throws IOException {
        enviar(ex, codigo, "application/json","{\"error\":"+ js(nombrerror) + ",\"mensaje\":" +js(cuerpoerror));
    }

}
