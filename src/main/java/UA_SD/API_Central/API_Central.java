package UA_SD.API_Central;

import UA_SD.WM_Central.Cifrado;
import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

import javax.crypto.KeyGenerator;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.URLDecoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.Base64;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;


public class API_Central {
    private static final String REGISTRY_URL = System.getenv("REGISTRY_URL");
    private static final String CLAVE_API = System.getenv("CLAVE_API_CENTRAL");
    //Si en 6 segundos no llega ninguna foto, damos la Central por caida
    private static final long MAX_SIN_NOTICIAS_MS = 6000;

    private final HttpServer server;
    private final HttpClient clienteHttp = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();
    private final KafkaProducer<String, String> producer;
    //Ultima foto del estado que nos ha mandado la Central (null si todavia no ha llegado ninguna)
    private volatile JsonObject ultimoEstado = null;
    private volatile long ultimaActualizacion = 0;

    public API_Central(int puerto, String ipKafka, String puertoKafka) throws IOException {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, ipKafka + ":" + puertoKafka);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        this.producer = new KafkaProducer<>(props);
        iniciarConsumidorEstado(ipKafka, puertoKafka);

        this.server = HttpServer.create(new InetSocketAddress(puerto), 0);
        server.createContext("/ws", ex -> proteger(ex, this::manejarWS));
        server.createContext("/auth", ex -> proteger(ex, this::manejarAuth));
        server.createContext("/operarios", ex -> proteger(ex, this::manejarOperarios));
        server.createContext("/riegos", ex -> proteger(ex, this::manejarRiegos));
        server.createContext("/eventos", ex -> proteger(ex, this::manejarEventos));
        server.createContext("/estado", ex -> proteger(ex, this::manejarEstado));
        server.setExecutor(Executors.newFixedThreadPool(4));
    }

    public void iniciar() {
        server.start();
        System.out.println("[API_Central] escuchando en el puerto " + server.getAddress().getPort());
    }

    public static void main(String[] args) {
        if (args.length < 2) {
            System.out.println("Indicame ip_broker_kafka puerto_broker_kafka [puerto_api]");
            System.exit(1);
        }
        if (CLAVE_API == null || CLAVE_API.isBlank() || REGISTRY_URL == null || REGISTRY_URL.isBlank()) {
            System.out.println("Faltan las variables de entorno CLAVE_API_CENTRAL y/o REGISTRY_URL");
            System.exit(1);
        }
        //En Railway el puerto viene en PORT; en local se puede pasar como tercer argumento
        String puerto = System.getenv("PORT");
        if (puerto == null) {
            if (args.length >= 3) {
                puerto = args[2];
            } else {
                puerto = "8081";
            }
        }
        try {
            new API_Central(Integer.parseInt(puerto), args[0], args[1]).iniciar();
        } catch (IOException e) {
            System.err.println("No se pudo iniciar API_Central: " + e.getMessage());
        }
    }


    //Escucha las fotos del estado que manda la Central y se queda con la ultima.
    //Cada arranque usa un grupo nuevo para leer solo lo nuevo y no todas las fotos antiguas.
    private void iniciarConsumidorEstado(String ipKafka, String puertoKafka) {
        Thread hilo = new Thread(() -> {
            Properties props = new Properties();
            props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, ipKafka + ":" + puertoKafka);
            props.put(ConsumerConfig.GROUP_ID_CONFIG, "grupo-api-central-" + UUID.randomUUID());
            props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "latest");
            props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
            props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
            KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props);
            consumer.subscribe(Collections.singletonList("central_api"));
            while (true) {
                try {
                    ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(200));
                    for (ConsumerRecord<String, String> record : records) {
                        ultimoEstado = JsonParser.parseString(record.value()).getAsJsonObject();
                        ultimaActualizacion = System.currentTimeMillis();
                    }
                } catch (Exception e) {
                    System.err.println("[API_Central] Error leyendo el estado de la Central: " + e.getMessage());
                }
            }
        });
        hilo.setDaemon(true);
        hilo.start();
    }

    //Cifra el mensaje con CLAVE_API_CENTRAL y se lo manda a la Central. Esperamos a que Kafka lo confirme
    //para saber si de verdad ha salido (devuelve false si Kafka no esta disponible).
    private boolean enviarACentral(JsonObject mensaje, String idWS) {
        try {
            String cifrado = Cifrado.encrypt(mensaje.toString(), CLAVE_API);
            producer.send(new ProducerRecord<>("api_central", idWS, cifrado)).get(5, TimeUnit.SECONDS);
            return true;
        } catch (Exception e) {
            System.err.println("[API_Central] No se pudo enviar a la Central por Kafka: " + e.getMessage());
            return false;
        }
    }

    // Construye el JSON, lo cifra con CLAVE_API_CENTRAL y lo envía a Kafka
    private void enviarAccionAdmin(HttpExchange ex, String id, String tipo, String accionTexto) throws IOException {
        if (id == null || id.isBlank()) {
            error(ex, 400, "ID_INVALIDO", "Falta el identificador de estación");
            return;
        }
        if (ultimoEstado != null && buscarEstacion(id) == null) {
            error(ex, 404, "WS_NO_ENCONTRADA", "La " + id + " no está registrada");
            return;
        }
        JsonObject msg = new JsonObject();
        msg.addProperty("tipo", tipo);
        msg.addProperty("ws_id", id);
        msg.addProperty("ip", ex.getRemoteAddress().getAddress().getHostAddress());
        if (!enviarACentral(msg, id)) {
            error(ex, 503, "KAFKA_NO_DISPONIBLE", "No se pudo avisar a la Central");
            return;
        }
        JsonObject resp = new JsonObject();
        resp.addProperty("ok", true);
        resp.addProperty("ws_id", id);
        resp.addProperty("accion", accionTexto);
        enviar(ex, 200, resp.toString());
    }

    private boolean centralDisponible() {
        return ultimoEstado != null && System.currentTimeMillis() - ultimaActualizacion < MAX_SIN_NOTICIAS_MS;
    }

    //Devuelve una lista de la ultima foto (o una lista vacia si todavia no ha llegado ninguna)
    private JsonArray listaDelEstado(String nombre) {
        JsonObject estado = ultimoEstado;
        if (estado == null || !estado.has(nombre)) {
            return new JsonArray();
        }
        return estado.getAsJsonArray(nombre);
    }

    private JsonObject buscarEstacion(String id) {
        JsonArray lista = listaDelEstado("estaciones");
        for (int i = 0; i < lista.size(); i++) {
            JsonObject e = lista.get(i).getAsJsonObject();
            if (e.get("ws_id").getAsString().equalsIgnoreCase(id)) {
                return e;
            }
        }
        return null;
    }

    //Pregunta al Registry si la credencial de una estacion es valida.
    private boolean validarEnRegistry(String wsId, String credencial) {
        try {
            String url = REGISTRY_URL + "/ws/" + wsId + "/validar";
            JsonObject cuerpo = new JsonObject();
            cuerpo.addProperty("credencial", credencial);
            HttpRequest request = HttpRequest.newBuilder().uri(URI.create(url))
                    .timeout(Duration.ofSeconds(10))
                    .header("Content-Type", "application/json")
                    .POST(HttpRequest.BodyPublishers.ofString(cuerpo.toString())).build();
            HttpResponse<String> response = clienteHttp.send(request, HttpResponse.BodyHandlers.ofString());
            if (response.statusCode() != 200) {
                return false;
            }
            JsonObject resp = JsonParser.parseString(response.body()).getAsJsonObject();
            return resp.get("valida").getAsBoolean();
        } catch (Exception e) {
            System.out.println("[API_Central] Registry no disponible");
            throw new IllegalStateException("REGISTRY_NO_DISPONIBLE");
        }
    }

    //Genera una clave AES de 256 bits aleatoria y la devuelve en base64
    private String generarclave() {
        try {
            KeyGenerator generar = KeyGenerator.getInstance("AES");
            generar.init(256);
            return Base64.getEncoder().encodeToString(generar.generateKey().getEncoded());
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

   //Ayudas HTTP

    private interface Manejador {
        void atender(HttpExchange ex) throws Exception;
    }

    //Si algo falla, responde con un error en vez de colgarse y siempre cierra la conexion
    private void proteger(HttpExchange ex, Manejador m) throws IOException {
        try {
            if (ex.getRequestMethod().equalsIgnoreCase("OPTIONS")) {
                ex.getResponseHeaders().set("Access-Control-Allow-Origin", "*");
                ex.getResponseHeaders().set("Access-Control-Allow-Methods", "GET, POST, PUT, OPTIONS");
                ex.getResponseHeaders().set("Access-Control-Allow-Headers", "Content-Type");
                ex.sendResponseHeaders(204, -1);
                return;
            }
            m.atender(ex);
        } catch (Exception e) {
            System.err.println("[API_Central] Error: " + e);
            try {
                error(ex, 500, "ERROR_INTERNO", "Error interno");
            } catch (Exception ignorada) {
                //Si ya se habian enviado las cabeceras no se puede hacer nada mas
            }
        } finally {
            ex.close();
        }
    }

    //Responde con un codigo y un JSON. Añade la cabecera CORS para que el Front pueda llamar desde otro dominio.
    private static void enviar(HttpExchange ex, int codigo, String cuerpo) throws IOException {
        byte[] datos = cuerpo.getBytes(StandardCharsets.UTF_8);
        ex.getResponseHeaders().set("Content-Type", "application/json");
        ex.getResponseHeaders().set("Cache-Control", "no-store");
        ex.getResponseHeaders().set("Access-Control-Allow-Origin", "*");
        ex.sendResponseHeaders(codigo, datos.length);
        try (OutputStream os = ex.getResponseBody()) {
            os.write(datos);
        }
    }

    //Formato de error que acordamos
    private static void error(HttpExchange ex, int codigo, String nombrerror, String mensaje) throws IOException {
        JsonObject e = new JsonObject();
        e.addProperty("error", nombrerror);
        e.addProperty("mensaje", mensaje);
        enviar(ex, codigo, e.toString());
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

    private static String texto(JsonObject obj, String campo) {
        if (!obj.has(campo) || obj.get(campo).isJsonNull()) {
            return null;
        }
        return obj.get(campo).getAsString();
    }

    // ---------------------------------------------------------------- Rutas

    //GET /ws, GET /ws/{id} y PUT /ws/{id}/clima (lo usa WM_W)
    private void manejarWS(HttpExchange ex) throws IOException {
        String metodo = ex.getRequestMethod();
        String[] partes = ex.getRequestURI().getPath().split("/");
        if (metodo.equalsIgnoreCase("GET") && partes.length == 2) {
            enviar(ex, 200, listaDelEstado("estaciones").toString());
        }
        else if (metodo.equalsIgnoreCase("GET") && partes.length == 3) {
            JsonObject est = buscarEstacion(partes[2]);
            if (est == null) {
                error(ex, 404, "WS_NO_ENCONTRADA", "La " + partes[2] + " no está registrada");
            } else {
                enviar(ex, 200, est.toString());
            }
        }
        else if (metodo.equalsIgnoreCase("PUT") && partes.length == 4 && partes[3].equalsIgnoreCase("clima")) {
            String id = partes[2];
            JsonObject obj;
            try {
                obj = JsonParser.parseString(new String(ex.getRequestBody().readAllBytes(), StandardCharsets.UTF_8)).getAsJsonObject();
            } catch (Exception e) {
                error(ex, 400, "JSON_INVALIDO", "El cuerpo no es un JSON válido");
                return;
            }
            if (texto(obj, "estado") == null || texto(obj, "temp") == null || texto(obj, "ciudad") == null) {
                error(ex, 400, "FALTAN_CAMPOS", "Faltan estado, temp o ciudad");
                return;
            }
            //Solo podemos comprobar si existe cuando tenemos una foto de la Central
            if (ultimoEstado != null && buscarEstacion(id) == null) {
                error(ex, 404, "WS_NO_ENCONTRADA", "La " + id + " no está registrada");
                return;
            }
            JsonObject msg = new JsonObject();
            msg.addProperty("tipo", "CLIMA");
            msg.addProperty("ws_id", id);
            msg.addProperty("estado", texto(obj, "estado"));
            msg.addProperty("motivo", texto(obj, "motivo"));
            msg.addProperty("temp", texto(obj, "temp"));
            msg.addProperty("ciudad", texto(obj, "ciudad"));
            msg.addProperty("ip", ex.getRemoteAddress().getAddress().getHostAddress());
            if (!enviarACentral(msg, id)) {
                error(ex, 503, "KAFKA_NO_DISPONIBLE", "No se pudo avisar a la Central");
                return;
            }
            JsonObject resp = new JsonObject();
            resp.addProperty("ws_id", id);
            resp.addProperty("clima", texto(obj, "estado"));
            enviar(ex, 200, resp.toString());
        } else if (metodo.equalsIgnoreCase("POST") && partes.length == 4 && partes[3].equalsIgnoreCase("bloquear")) {
            enviarAccionAdmin(ex, partes[2], "BLOQUEAR", "Estación bloqueada");
        }
        else if (metodo.equalsIgnoreCase("POST") && partes.length == 4 && partes[3].equalsIgnoreCase("activar")) {
            enviarAccionAdmin(ex, partes[2], "ACTIVAR", "Estación activada");
        }
        else if (metodo.equalsIgnoreCase("POST") && partes.length == 4 && partes[3].equalsIgnoreCase("revocar-clave")) {
            enviarAccionAdmin(ex, partes[2], "REVOCAR_CLAVE", "Clave revocada");
        }
        else {
            error(ex, 404, "RUTA_NO_ENCONTRADA", "No existe " + metodo + " " + ex.getRequestURI().getPath());
        }
    }

    //POST /auth: valida la credencial en el Registry, genera la clave, se la manda a la Central y se la devuelve al Monitor
    private void manejarAuth(HttpExchange ex) throws IOException {
        if (!ex.getRequestMethod().equalsIgnoreCase("POST")) {
            error(ex, 405, "METODO_NO_PERMITIDO", "Usa POST");
            return;
        }
        JsonObject obj;
        try {
            obj = JsonParser.parseString(new String(ex.getRequestBody().readAllBytes(), StandardCharsets.UTF_8)).getAsJsonObject();
        } catch (Exception e) {
            error(ex, 400, "JSON_INVALIDO", "El cuerpo no es un JSON válido");
            return;
        }
        String wsId = texto(obj, "ws_id");
        String ubicacion = texto(obj, "ubicacion");
        String credencial = texto(obj, "credencial");
        if (wsId == null || ubicacion == null || credencial == null) {
            error(ex, 400, "FALTAN_CAMPOS", "Faltan ws_id, ubicacion o credencial");
            return;
        }
        String ip = ex.getRemoteAddress().getAddress().getHostAddress();
        boolean valida;
        try {
            valida = validarEnRegistry(wsId, credencial);
        } catch (IllegalStateException e) {
            // El Registry no contesta: no es culpa de la credencial, así que no damos 401
            error(ex, 503, "REGISTRY_NO_DISPONIBLE", "El Registry no responde, prueba más tarde");
            return;
        }
        if (!valida) {
            JsonObject fallo = new JsonObject();
            fallo.addProperty("tipo", "AUTH_FAIL");
            fallo.addProperty("ws_id", wsId);
            fallo.addProperty("ip", ip);
            enviarACentral(fallo, wsId);
            error(ex, 401, "AUTH_FAIL", "Credencial no valida o WS no registrada");
            return;
        }
        String clave = generarclave();
        JsonObject msg = new JsonObject();
        msg.addProperty("tipo", "CLAVE");
        msg.addProperty("ws_id", wsId);
        msg.addProperty("ubicacion", ubicacion);
        msg.addProperty("clave", clave);
        msg.addProperty("ip", ip);
        //Si la clave no llega a Kafka no se la damos al Monitor, porque la Central nunca la conoceria
        if (!enviarACentral(msg, wsId)) {
            error(ex, 503, "KAFKA_NO_DISPONIBLE", "No se pudo entregar la clave a la Central");
            return;
        }
        JsonObject resp = new JsonObject();
        resp.addProperty("ws_id", wsId);
        resp.addProperty("clave", clave);
        enviar(ex, 200, resp.toString());
    }

    //GET /riegos: riegos en curso
    private void manejarRiegos(HttpExchange ex) throws IOException {
        if (!ex.getRequestMethod().equalsIgnoreCase("GET")) {
            error(ex, 405, "METODO_NO_PERMITIDO", "Solo GET en riegos");
            return;
        }
        enviar(ex, 200, listaDelEstado("riegos").toString());
    }

    //GET /operarios: operarios que estan regando
    private void manejarOperarios(HttpExchange ex) throws IOException {
        if (!ex.getRequestMethod().equalsIgnoreCase("GET")) {
            error(ex, 405, "METODO_NO_PERMITIDO", "Solo GET en operarios");
            return;
        }
        enviar(ex, 200, listaDelEstado("operarios").toString());
    }

    //GET /eventos?limit=N: ultimos eventos de la auditoria de la Central (vienen en la foto)
    private void manejarEventos(HttpExchange ex) throws IOException {
        if (!ex.getRequestMethod().equalsIgnoreCase("GET")) {
            error(ex, 405, "METODO_NO_PERMITIDO", "Solo GET en eventos");
            return;
        }
        int limit = 50;
        Map<String, String> q = parametros(ex.getRequestURI().getRawQuery());
        if (q.containsKey("limit")) {
            try {
                limit = Integer.parseInt(q.get("limit"));
            } catch (NumberFormatException e) {
                //Si no es un numero dejamos 50
            }
        }
        JsonArray todos = listaDelEstado("eventos");
        JsonArray resultado = new JsonArray();
        for (int i = 0; i < todos.size() && i < limit; i++) {
            resultado.add(todos.get(i));
        }
        enviar(ex, 200, resultado.toString());
    }

    //GET /estado: si la Central esta viva y cuando llego la ultima foto (para que el Front pueda avisar)
    private void manejarEstado(HttpExchange ex) throws IOException {
        JsonObject resp = new JsonObject();
        resp.addProperty("central_disponible", centralDisponible());
        JsonElement fecha = null;
        if (ultimoEstado != null && ultimoEstado.has("fecha")) {
            fecha = ultimoEstado.get("fecha");
        }
        resp.add("ultima_actualizacion", fecha);
        resp.addProperty("hora_api", Instant.now().toString());
        enviar(ex, 200, resp.toString());
    }
}