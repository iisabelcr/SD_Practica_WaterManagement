package UA_SD.WM_Registry;

import com.sun.net.httpserver.Headers;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import com.sun.net.httpserver.HttpsConfigurator;
import com.sun.net.httpserver.HttpsServer;

import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import java.io.*;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.security.KeyStore;
import java.time.Instant;
import java.time.format.DateTimeFormatter;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Servidor REST de registro y gestión de credenciales de las WS.
 * WM_Registry
 */
public class WM_Registry {
    // Atributos de la clase:
    private static final Map<String, RegistroEstacion> estaciones = new ConcurrentHashMap<>();
    private static final Path LOG_FILE = Path.of("registry_audit.log");
    private static final Object LOG_LOCK = new Object();

    /**
     * Carga el almacén de claves PCKS12 y configura el SSLContext TLS para servir HTTPS.
     * @param keystorePath
     * @param password
     * @return ctx: SSLContext TLS
     * @throws Exception
     */
    private static SSLContext crearSslContext(String keystorePath, char[] password) throws Exception {
        KeyStore ks = KeyStore.getInstance("PKCS12");
        try (InputStream fis = new FileInputStream(keystorePath)) {
            ks.load(fis, password);
        }
        KeyManagerFactory kmf = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
        kmf.init(ks, password);

        SSLContext ctx = SSLContext.getInstance("TLS");
        ctx.init(kmf.getKeyManagers(), null, null);
        return ctx;
    }



    /**
     * Enruta cada petición HTTP/HTTPS según el método y la ruta.
     * Extrae la IP del cliente y captura errores.
     * @param exchange
     * @throws IOException
     */
    private static void manejarWs(HttpExchange exchange) throws IOException {
        try {
            // Se extrae el método, la ruta y la IP:
            String metodo = exchange.getRequestMethod().toUpperCase(Locale.ROOT);
            String ruta = exchange.getRequestURI().getPath();
            String ipCliente = obtenerIpCliente(exchange);

            // Eliminamos el prefijo "/ws" para tener la subruta limpia:
            String resto = ruta.startsWith("/ws") ? ruta.substring(3) : "";
            if (resto.startsWith("/")) {
                resto = resto.substring(1);
            }

            // Si la subruta está vacía: GET /ws y POST /ws
            if (resto.isEmpty()) {
                if ("GET".equals(metodo)) {
                    listarEstaciones(exchange);
                } else if ("POST".equals(metodo)) {
                    altaEstacion(exchange, ipCliente);
                } else {
                    enviarError(exchange, 405, "Método no permitido");
                }

                return;
            }

            // Se divide la subruta para identificar la información:
            String[] segmentos = resto.split("/");
            String idWS = segmentos[0];

            // POST /ws/{ws_id}/validar:
            if (segmentos.length == 2 && "validar".equals(segmentos[1]) && "POST".equals(metodo)) {
                validarCredencial(exchange, idWS, ipCliente);
                return;
            }

            // Comprobamos los métodos restantes:
            if (segmentos.length == 1) {
                switch (metodo) {
                    case "GET": consultarEstacion(exchange, idWS); break;
                    case "DELETE": bajaEstacion(exchange, idWS, ipCliente); break;
                    case "PUT": actualizarUbicacion(exchange, idWS, ipCliente); break;
                    default: enviarError(exchange, 405, "Método no permitido");
                }

                return;
            }

            enviarError(exchange, 404, "Recurso no encontrado");

        } catch (Exception e) {
            escribirLog("SISTEMA", ipClienteSeguro(exchange), "ERROR", "Error interno en Registry: " + e.getMessage());
            enviarError(exchange, 500, "Error interno del servidor");
        }
    }



    /**
     * Procedimiento que registra una WS.
     * @param exchange
     * @param ipCliente
     * @throws IOException
     */
    private static void altaEstacion(HttpExchange exchange, String ipCliente) throws IOException {
        // Se lee el JSON de la petición HTTP entrante:
        String body = leerCuerpo(exchange);

        // Se extrae los campos requeridos del JSON recibido:
        String idWS = extraerCampoJson(body, "ws_id");
        String ubicacion = extraerCampoJson(body, "ubicacion");

        // Se verifica que ambos campos existan y no estén vacíos:
        if (idWS == null || idWS.isBlank() || ubicacion == null || ubicacion.isBlank()) {
            enviarError(exchange, 400, "Faltan campos obligatorios: ws_id y ubicacion");
            return;
        }

        // Eliminamos cualquier espacio en blanco:
        idWS = idWS.trim();
        ubicacion = ubicacion.trim();

        // Comprobamos si existe una estación activa con ese identificador:
        RegistroEstacion existente = estaciones.get(idWS);
        if (existente != null && existente.isActiva()) {
            escribirLog(idWS, ipCliente, "ALTA_DUPLICADA", "Intento de alta duplicada para " + idWS);
            enviarError(exchange, 409, "La estación " + idWS + " ya está registrada");
            return;
        }

        RegistroEstacion.ResultadoCreacion resultado = RegistroEstacion.crearNueva(idWS, ubicacion);
        estaciones.put(idWS, resultado.estacion()); // Almacenamos la estación en el map
        DatabaseRegistry.guardarEstacion(resultado.estacion(), resultado.estacion().getCredencialHash()); // Se guarda la estación en la BD

        escribirLog(idWS, ipCliente, "ALTA", "Ubicación: " + ubicacion);

        // Se genera la respuesta JSON:
        String jsonRespuesta = String.format(
                "{\"ws_id\":\"%s\",\"ubicacion\":\"%s\",\"fecha_alta\":\"%s\",\"credencial\":\"%s\"}",
                escaparJson(resultado.estacion().getIdWS()),
                escaparJson(resultado.estacion().getUbicacion()),
                escaparJson(resultado.estacion().getFechaAlta()),
                escaparJson(resultado.credencialEnClaro())
        );
        enviarJson(exchange, 201, jsonRespuesta);
    }



    /**
     * Consulta los datos de una estación activa.
     * @param exchange
     * @param idWS
     * @throws IOException
     */
    private static void consultarEstacion(HttpExchange exchange, String idWS) throws IOException {
        RegistroEstacion estacion = estaciones.get(idWS); // La almacenamos en una variable

        // Si no existe o está dada de baja, finaliza la función:
        if (estacion == null || !estacion.isActiva()) {
            enviarError(exchange, 404, "Estación no encontrada");
            return;
        }

        // Se genera la respuesta JSON:
        String json = String.format(
                "{\"ws_id\":\"%s\",\"ubicacion\":\"%s\",\"fecha_alta\":\"%s\"}",
                escaparJson(estacion.getIdWS()),
                escaparJson(estacion.getUbicacion()),
                escaparJson(estacion.getFechaAlta())
        );
        enviarJson(exchange, 200, json);
    }



    /**
     * Lista todas las estaciones actualmente activas.
     * @param exchange
     * @throws IOException
     */
    private static void listarEstaciones(HttpExchange exchange) throws IOException {
        List<String> items = new ArrayList<>();
        
        for (RegistroEstacion est : estaciones.values()) {
            if (est.isActiva()) {
                // Se genera la respuesta JSON para cada estación y se almacena en la lista:
                items.add(String.format(
                        "{\"ws_id\":\"%s\",\"ubicacion\":\"%s\",\"fecha_alta\":\"%s\"}",
                        escaparJson(est.getIdWS()),
                        escaparJson(est.getUbicacion()),
                        escaparJson(est.getFechaAlta())
                ));
            }
        }
        enviarJson(exchange, 200, "[" + String.join(",", items) + "]");
    }



    /**
     * Procedimiento que da de baja una WS activa.
     * @param exchange
     * @param idWS
     * @param ipCliente
     * @throws IOException
     */
    private static void bajaEstacion(HttpExchange exchange, String idWS, String ipCliente) throws IOException {
        RegistroEstacion estacion = estaciones.get(idWS); // Almacenamos la estación en una variable

        // Comprobamos que la estación sí exista y no esté dada de baja ya:
        if (estacion == null || !estacion.isActiva()) {
            escribirLog(idWS, ipCliente, "BAJA_FALLIDA", "Estación inexistente o ya dada de baja");
            enviarError(exchange, 404, "Estación no encontrada");
            return;
        }

        // Se obtiene la credencial enviada en la cabecera HTTP:
        String credencial = obtenerCabecera(exchange.getRequestHeaders(), "X-WS-Credencial");
        if (!estacion.coincideCredencial(credencial)) { // Se verifica su validez
            escribirLog(idWS, ipCliente, "BAJA_FALLIDA", "Credencial incorrecta en baja de " + idWS);
            enviarError(exchange, 401, "Credencial incorrecta");
            return;
        }

        estacion.setActiva(false);
        DatabaseRegistry.marcarBaja(idWS); // Se marca la estación como dada de baja en la BD
        escribirLog(idWS, ipCliente, "BAJA", "Baja tramitada correctamente");

        // Se genera la respuesta JSON:
        enviarJson(exchange, 200, String.format("{\"ws_id\":\"%s\",\"baja\":true}", escaparJson(idWS)));
    }



    /**
     * Procedimiento que valida la credencial de una WS.
     * @param exchange
     * @param idWS
     * @param ipCliente
     * @throws IOException
     */
    private static void validarCredencial(HttpExchange exchange, String idWS, String ipCliente) throws IOException {
        String body = leerCuerpo(exchange); // Se lee el JSON de la petición HTTP entrante

        String credencial = extraerCampoJson(body, "credencial"); // Se extrae la credencial del JSON recibido

        RegistroEstacion estacion = estaciones.get(idWS);
        boolean valida = (estacion != null && estacion.isActiva() && estacion.coincideCredencial(credencial));

        escribirLog(idWS, ipCliente, "VALIDAR_CREDENCIAL", "Resultado validacion=" + valida);

        // Se genera la respuesta JSON:
        enviarJson(exchange, 200, "{\"valida\":" + valida + "}");
    }



    /**
     * Procedimiento que actualiza la ubicación de una WS activa.
     * @param exchange
     * @param idWS
     * @param ipCliente
     * @throws IOException
     */
    private static void actualizarUbicacion(HttpExchange exchange, String idWS, String ipCliente) throws IOException {
        RegistroEstacion estacion = estaciones.get(idWS);

        // Comprobamos que la estación exista y esté activa:
        if (estacion == null || !estacion.isActiva()) {
            enviarError(exchange, 404, "Estación no encontrada");
            return;
        }

        // Se obtiene la credencial enviada en la cabecera HTTP:
        String credencial = obtenerCabecera(exchange.getRequestHeaders(), "X-WS-Credencial");

        // Se verifica que la credencial coincida con la almacenada:
        if (!estacion.coincideCredencial(credencial)) {
            enviarError(exchange, 401, "Credencial incorrecta");
            return;
        }

        // Se lee el JSON de la petición HTTP entrante:
        String body = leerCuerpo(exchange);

        // Se extrae la nueva ubicación del JSON recibido:
        String nuevaUbicacion = extraerCampoJson(body, "ubicacion");
        if (nuevaUbicacion == null || nuevaUbicacion.isBlank()) { // Si no existe o está vacía, error
            enviarError(exchange, 400, "Falta el campo ubicacion");
            return;
        }

        estacion.setUbicacion(nuevaUbicacion.trim()); // Se establece la nueva ubicación
        DatabaseRegistry.guardarEstacion(estacion, estacion.getCredencialHash());
        escribirLog(idWS, ipCliente, "ACTUALIZAR_UBICACION", "Nueva ubicación: " + estacion.getUbicacion());

        // Se genera la respuesta JSON:
        String json = String.format(
                "{\"ws_id\":\"%s\",\"ubicacion\":\"%s\",\"fecha_alta\":\"%s\"}",
                escaparJson(estacion.getIdWS()),
                escaparJson(estacion.getUbicacion()),
                escaparJson(estacion.getFechaAlta())
        );
        enviarJson(exchange, 200, json);
    }



    /**
     * Escribe una línea de log en formato JSON en el archivo de auditoría y en la consola.
     * @param quien
     * @param ip
     * @param accion
     * @param detalle
     */
    private static void escribirLog(String quien, String ip, String accion, String detalle) {
        String fechaIso = DateTimeFormatter.ISO_INSTANT.format(Instant.now());
        String lineaJson = String.format(
                "{\"fecha\":\"%s\",\"origen\":\"REGISTRY\",\"quien\":\"%s\",\"ip\":\"%s\",\"accion\":\"%s\",\"detalle\":\"%s\"}",
                escaparJson(fechaIso),
                escaparJson(quien),
                escaparJson(ip),
                escaparJson(accion),
                escaparJson(detalle)
        );

        // Se sincroniza el acceso al archivo de log para evitar problemas de concurrencia:
        synchronized (LOG_LOCK) {
            System.out.println(lineaJson);
            try {
                Files.writeString(
                        LOG_FILE,
                        lineaJson + System.lineSeparator(),
                        StandardCharsets.UTF_8,
                        StandardOpenOption.CREATE,
                        StandardOpenOption.APPEND
                );
            } catch (IOException e) {
                System.err.println("Error escribiendo log de Registry: " + e.getMessage());
            }
        }
    }



    /**
     * Obtiene el valor de una cabecera HTTP.
     * Ignora mayúsculas/minúsculas.
     * @param headers
     * @param nombre
     * @return valor de la cabecera o null si no existe
     */
    private static String obtenerCabecera(Headers headers, String nombre) {
        List<String> valores = headers.get(nombre); // Se obtiene la lista de valores de la cabecera

        // Si no hay valores, se busca ignorando mayúsculas/minúsculas:
        if (valores == null || valores.isEmpty()) {
            for (Map.Entry<String, List<String>> entry : headers.entrySet()) {
                if (entry.getKey() != null && entry.getKey().equalsIgnoreCase(nombre) && !entry.getValue().isEmpty()) {
                    return entry.getValue().get(0);
                }
            }

            return null;
        }

        return valores.get(0);
    }



    /**
     * Obtiene la IP del cliente desde la cabecera X-Forwarded-For o desde la conexión directa.
     * @param exchange
     * @return
     */
    private static String obtenerIpCliente(HttpExchange exchange) {
        String forwarded = obtenerCabecera(exchange.getRequestHeaders(), "X-Forwarded-For"); // Obtenemos la cabecera

        // Si existe, se toma la primera IP de la lista:
        if (forwarded != null && !forwarded.isBlank()) {
            return forwarded.split(",")[0].trim();
        }

        InetSocketAddress remote = exchange.getRemoteAddress(); // Obtenemos la dirección del cliente
        return (remote != null && remote.getAddress() != null) ? remote.getAddress().getHostAddress() : "desconocida";
    }



    /**
     * Obtiene la IP del cliente de manera segura, manejando excepciones.
     * @param exchange
     * @return IP del cliente o "desconocida" si ocurre un error
     */
    private static String ipClienteSeguro(HttpExchange exchange) {
        try {
            return obtenerIpCliente(exchange);
        } catch (Exception e) {
            return "desconocida";
        }
    }



    /**
     * Lee el cuerpo de la petición HTTP y lo devuelve como String.
     * @param exchange
     * @return cuerpo de la petición
     * @throws IOException
     */
    private static String leerCuerpo(HttpExchange exchange) throws IOException {
        try (InputStream is = exchange.getRequestBody()) {
            return new String(is.readAllBytes(), StandardCharsets.UTF_8);
        }
    }



    /**
     * Extrae el valor de un campo específico del JSON.
     * @param json
     * @param campo
     * @return valor del campo o null si no existe
     */
    private static String extraerCampoJson(String json, String campo) {
        if (json == null) return null;

        Pattern p = Pattern.compile("\"" + Pattern.quote(campo) + "\"\\s*:\\s*\"((?:\\\\.|[^\"\\\\])*)\"");
        Matcher m = p.matcher(json);

        return m.find() ? m.group(1).replace("\\\"", "\"").replace("\\\\", "\\") : null;
    }



    /**
     * Escapa caracteres especiales en un String para que sea válido en JSON.
     * Esto se hace para garantizar que el JSON sea válido y seguro.
     * @param s
     * @return String escapado
     */
    private static String escaparJson(String s) {
        if (s == null) return "";
        return s.replace("\\", "\\\\")
                .replace("\"", "\\\"")
                .replace("\n", "\\n")
                .replace("\r", "\\r");
    }



    /**
     * Envía una respuesta JSON al cliente con el código HTTP especificado.
     * @param exchange
     * @param codigo
     * @param json
     * @throws IOException
     */
    private static void enviarJson(HttpExchange exchange, int codigo, String json) throws IOException {
        byte[] bytes = json.getBytes(StandardCharsets.UTF_8); // Se codifica en bytes
        Headers headers = exchange.getResponseHeaders(); // Se obtienen las cabeceras de la respuesta

        headers.set("Content-Type", "application/json; charset=UTF-8"); // Se establece el tipo de contenido
        exchange.sendResponseHeaders(codigo, bytes.length); // Se envía la información
        
        // Se escribe el cuerpo de la respuesta en el OutputStream:
        try (OutputStream os = exchange.getResponseBody()) {
            os.write(bytes);
        }
    }



    /**
     * Envía un mensaje de error JSON al cliente.
     * @param exchange
     * @param codigo
     * @param mensaje
     * @throws IOException
     */
    private static void enviarError(HttpExchange exchange, int codigo, String mensaje) throws IOException {
        String json = String.format("{\"error\":\"%s\",\"codigo\":%d}", escaparJson(mensaje), codigo);
        enviarJson(exchange, codigo, json);
    }



    /**
     * Programa principal.
     * @param args
     * @throws Exception
     */
    public static void main(String[] args) throws Exception {
        // Manejo de los argumentos:
        int puerto = Integer.parseInt(System.getenv().getOrDefault("PORT", args.length > 0 ? args[0] : "8443"));
        String keystorePath = System.getenv().getOrDefault("TLS_KEYSTORE_PATH", args.length > 1 ? args[1] : "");
        String keystorePass = System.getenv().getOrDefault("TLS_KEYSTORE_PASS", args.length > 2 ? args[2] : "");

        DatabaseRegistry.initDatabase(); // Se inicializa la base de datos SQLite

        // Se obtienen los registros desde la BD. De esta forma, se conocerán las estaciones previas a un reinicio:
        List<RegistroEstacion> registros = DatabaseRegistry.listarEstaciones();
        for (RegistroEstacion reg : registros) {
            estaciones.put(reg.getIdWS(), reg); // Se cargan en el map de estaciones
        }

        HttpServer server; // Se declara el servidor HTTP

        // Si se proporciona un keystore, se inicia en HTTPS. En caso contrario, en HTTP:
        if (keystorePath != null && !keystorePath.isBlank()) {
            SSLContext sslContext = crearSslContext(keystorePath, keystorePass.toCharArray()); // Se crea el contexto SSL para el cifrado y autenticación

            HttpsServer httpsServer = HttpsServer.create(new InetSocketAddress(puerto), 0);

            httpsServer.setHttpsConfigurator(new HttpsConfigurator(sslContext)); // Se configura el servidor HTTPS
            server = httpsServer;
            System.out.println("WM_Registry iniciado en HTTPS en el puerto " + puerto);
        } else {
            server = HttpServer.create(new InetSocketAddress(puerto), 0);
            System.out.println("WM_Registry iniciado en HTTP (modo local de prueba) en el puerto " + puerto);
        }

        // Se crea el contexto para manejar las peticiones en la ruta /ws:
        server.createContext("/ws", WM_Registry::manejarWs);
        server.setExecutor(null);
        server.start();
    }
}