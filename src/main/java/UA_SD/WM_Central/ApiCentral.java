package UA_SD.WM_Central;

import UA_SD.MODELAJEDATOS.Estacion;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Map;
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
        server.createContext("/auth", ex -> proteger(ex, this::manejarAuth));
        server.createContext("/operarios", ex -> proteger(ex, this::manejarOperarios));
        server.createContext("/riegos", ex -> proteger(ex, this::manejarRiegos));
        server.createContext("/eventos", ex -> proteger(ex, this::manejarEventos));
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
        enviar(ex, codigo, "application/json","{\"error\":"+ js(nombrerror) + ",\"mensaje\":" +js(cuerpoerror)+"}");
    }

    private String jsonEstacion(Estacion est){
        String id = est.getId();
        String tclima;
        String[] cen= central.getClima(id);
        StringBuilder sb = new StringBuilder();

        if(cen==null){
            tclima="null";
        }
        else{
            StringBuilder stb = new StringBuilder();
            stb.append("{\"estado\":").append(js(cen[0])).append(",\"motivo\":").append(js(cen[1])).append(",\"temp\":").append(cen[2]).append(",\"ciudad\":").append(js(cen[3])).append("}");
            tclima=stb.toString();
        }
        //Aun no tiene clave
        StringBuilder stb2 = new StringBuilder();
        stb2.append("{\"ws_id\":").append(js(id)).append(",\"ubicacion\":").append(js(est.getUbicacion())).append(",\"estado\":").append(js(est.getEstado())).append(",\"conectada\":")
                .append(central.getMapeoestaciones().containsKey(id)).append(",\"tiene_clave\":").append(central.tieneClave(id)).append(",\"clima\":").append(tclima).append("}");
        return stb2.toString();
    }

    private void manejarWS(HttpExchange ex) throws IOException {
        String estado=" ";
        String motivo=" ";
        String temp=" ";
        String ciudad=" ";
        String metodo = ex.getRequestMethod();
        String[] partes=ex.getRequestURI().getPath().split("/");
        if(metodo.equalsIgnoreCase("OPTIONS")){
            ex.getResponseHeaders().set("Access-Control-Allow-Origin", "*");
            ex.getResponseHeaders().set("Access-Control-Allow-Methods", "GET, PUT, OPTIONS");
            ex.getResponseHeaders().set("Access-Control-Allow-Headers", "Content-Type");
            //Se pone menos -1 porque no tiene cuerpo
            ex.sendResponseHeaders(204, -1);
            return;
        }
        else if(metodo.equalsIgnoreCase("GET") && partes.length==2){
            StringBuilder sb = new StringBuilder("[");
            boolean primera = true;
            for(int i=0;i<central.getaestaciones().size();i++){
                if(!primera){
                    sb.append(",");
                }
                primera=false;
                sb.append(jsonEstacion(central.getaestaciones().get(i)));
            }
            sb.append("]");
            enviar(ex, 200, "application/json", sb.toString());
            return;
        }
        else if (metodo.equalsIgnoreCase("GET") && partes.length == 3){
            Estacion est= central.buscarEstacionMemoria(partes[2]);
            if(est==null){
                error(ex,404,"WS_NO_ENCONTRADA","La " + partes[2]+ " no está registrada");
            }
            else{
                enviar(ex, 200, "application/json", jsonEstacion(est));
            }
            return;
        }
        else if(metodo.equalsIgnoreCase("PUT") &&partes.length==4 && partes[3].equalsIgnoreCase("clima")){
            String cuerpo = new String(ex.getRequestBody().readAllBytes());
            JsonObject obj = JsonParser.parseString(cuerpo).getAsJsonObject();
            if(!obj.has("estado")){
                error(ex,400,"FALTAN_CAMPOS", "Falta el campo estado");
                return;
            }
            estado = obj.get("estado").getAsString();
            motivo=null;
            if(obj.has("motivo") && !obj.get("motivo").isJsonNull()){
                motivo=obj.get("motivo").getAsString();
            }
            temp= obj.get("temp").getAsString();
            ciudad= obj.get("ciudad").getAsString();
            Estacion est= central.buscarEstacionMemoria(partes[2]);
            if(est==null){
                error(ex,404,"WS_NO_ENCONTRADA","La " + partes[2]+ " no está registrada");
                return;
            }
            String ip = ex.getRemoteAddress().getAddress().getHostAddress();
            central.actualizarClima(partes[2], estado, motivo, temp, ciudad, ip);
            enviar(ex, 200, "application/json",
                    "{\"ws_id\":" + js(partes[2]) + ",\"clima\":" + js(estado) + "}");
            return;
        }
        else {
            error(ex, 404, "RUTA_NO_ENCONTRADA", "No existe " + metodo + " " + ex.getRequestURI().getPath());
        }
    }

    private static Map<String, String> parametros(String raw) {
        Map<String, String> m = new HashMap<>();
        if (raw == null) return m;
        for (String par : raw.split("&")) {
            int i = par.indexOf('=');
            if (i > 0) {
                m.put(URLDecoder.decode(par.substring(0, i), StandardCharsets.UTF_8),
                        URLDecoder.decode(par.substring(i + 1), StandardCharsets.UTF_8));
            }
        }
        return m;
    }

    public void manejarAuth(HttpExchange ex) throws IOException {
        String metodo = ex.getRequestMethod();
        if(!metodo.equalsIgnoreCase("POST")){
            error(ex,405,"METODO_NO_PERMITIDO","uso del post");
            return;
        }
        String cuerpo = new String(ex.getRequestBody().readAllBytes());
        JsonObject obj = JsonParser.parseString(cuerpo).getAsJsonObject();
        if (!obj.has("ws_id")||!obj.has("ubicacion")||!obj.has("credencial")) {
            error(ex, 400, "FALTAN_CAMPOS", "Faltan ws_id, ubicacion o credencial");
            return;
        }
        String wsId = obj.get("ws_id").getAsString();
        String ubicacion = obj.get("ubicacion").getAsString();
        String credencial = obj.get("credencial").getAsString();
        String ip = ex.getRemoteAddress().getAddress().getHostAddress();
        String clave=central.autentificar(wsId,ubicacion,credencial,ip);
        if(clave==null){
            error(ex, 401, "AUTH_FAIL", "Credencial no valida o WS no registrada");
            return;
        }
        enviar(ex,200, "application/json",
                "{\"ws_id\":" + js(wsId) + ",\"clave\":" + js(clave) + "}");
    }


    public void manejarRiegos(HttpExchange ex) throws IOException {
        String metodo = ex.getRequestMethod();
        if(!metodo.equalsIgnoreCase("GET")){
            error(ex,405,"RUTA_NO_ENCONTRADA","Solo GET en eventos");
            return;
        }
        StringBuilder sb = new StringBuilder("[");
        boolean primera = true;
        for(int i=0;i<central.getaestaciones().size();i++){
            if(central.getaestaciones().get(i).getEstado().equalsIgnoreCase("Watering")){
                if(!primera){
                    sb.append(",");
                }
                primera=false;
                sb.append("{\"ws_id\":").append(js(central.getaestaciones().get(i).getId()))
                        .append(",\"fo_id\":").append(js(central.getaestaciones().get(i).getOperarioId()))
                        .append(",\"caudal\":").append(central.getaestaciones().get(i).getCaudalactual())
                        .append(",\"volumen\":").append(central.getaestaciones().get(i).getVolumenacum())
                        .append(",\"estado\":\"EN_CURSO\"") .append("}");
            }
        }
        sb.append("]");
        enviar(ex, 200, "application/json", sb.toString());
    }
    public void manejarOperarios(HttpExchange ex) throws IOException {
        String metodo = ex.getRequestMethod();
        if(!metodo.equalsIgnoreCase("GET")){
            error(ex,404,"RUTA_NO_ENCONTRADA","Solo GET en eventos");
            return;
        }
        StringBuilder sb = new StringBuilder("[");
        boolean primera = true;
        for(int i=0;i<central.getaestaciones().size();i++){
            if(central.getaestaciones().get(i).getEstado().equalsIgnoreCase("WATERING") && central.getaestaciones().get(i).getOperarioId() != null && !central.getaestaciones().get(i).getOperarioId().equalsIgnoreCase("CENTRAL") && !central.getaestaciones().get(i).getOperarioId().equalsIgnoreCase("MANUAL")){
                if(!primera){
                    sb.append(",");
                }
                primera=false;
                sb.append("{\"fo_id\":").append(js(central.getaestaciones().get(i).getOperarioId()))       // ② empieza por { y con \"
                        .append(",\"estado\":\"REGANDO\"")           // ④ REGANDO
                        .append(",\"ws_id\":").append(js(central.getaestaciones().get(i).getId()))   // ③ con js()
                        .append(",\"ip\":null").append("}");
            }
        }
        sb.append("]");
        enviar(ex, 200, "application/json", sb.toString());
    }
    public void manejarEventos(HttpExchange ex) throws IOException {
        String metodo = ex.getRequestMethod();
        if(!metodo.equalsIgnoreCase("GET")){
            error(ex,404,"RUTA_NO_ENCONTRADA","Solo GET en eventos");
            return;
        }
        int limit=50;
        Map<String, String> q=parametros(ex.getRequestURI().getRawQuery());
        if (q.containsKey("limit")) {
            try {
                limit = Integer.parseInt(q.get("limit"));
            } catch (NumberFormatException e) {
            }
        }
        ArrayList<String> lineas=Auditoria.leerUltimos(limit);
        StringBuilder sb = new StringBuilder("[");
        boolean primera = true;
        for(int i=0;i<lineas.size();i++){
            if(!primera){
                sb.append(",");
            }
            primera=false;
            sb.append(lineas.get(i));
        }
        sb.append("]");
        enviar(ex, 200, "application/json", sb.toString());
    }
}
