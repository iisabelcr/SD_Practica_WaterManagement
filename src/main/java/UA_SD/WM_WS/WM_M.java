package UA_SD.WM_WS;

import java.io.*;
import java.net.*;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.time.Duration;
import java.util.Scanner;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

public class WM_M {
    // Atributos de la WS (compartidos por todos los hilos):
    private static String idWS;
    private static String ubicacion;
    private static String ipCentral;
    private static int puertoCentral;
    private static String registryUrl; // URL de registro (HTTPS)
    private static String apiCentralUrl; // URL de API_Central (HTTPS), para autenticarse con POST /auth

    // Estados de avería, seguridad y conexión:
    private static volatile Socket socketEngineActual = null;
    private static volatile String credencialWS = null;
    private static volatile String claveSimetricaWS = null; // Clave única entregada por WM_Central para el Engine
    private static volatile boolean registrada = false;
    private static volatile boolean autenticada = false;
    private static volatile boolean revocada = false; // Si Central revoca la clave, no se reautentica sola: hay que usar la opción 3 del menú
    private static volatile boolean averia = true; // Se inicializa a true hasta que se conecte el engine

    // Variables para la conexión con Central:
    private static Socket socketCentral;
    private static BufferedReader entradaCentral;
    private static PrintWriter salidaCentral;
    private static volatile boolean centralConectada = false;
    private static volatile boolean engineConectado = false;

    // Control de consola:
    private static volatile boolean menuActivo = false;
    private static volatile String ultimaFirmaEstado = null; // Firma para detectar cambios reales de estado

    // Tramas para la comuncicación del monitor con Central, una vez se haya autenticado:
    private static String tramaAveria() { return "LEAK|" + idWS; }
    private static String tramaRecuperacion() { return "LEAK_RESOLVED|" + idWS; }
    private static String tramaEstado() { return "STATUS|" + idWS + "|" + (centralConectada && autenticada ? "CENTRAL_OK" : "CENTRAL_KO"); }

    /**
     * Clase interna que permite la comunicación entre el Monitor y el Engine de la WS de forma asíncrona
     * HiloServidorEngine
     */
    static class HiloServidorEngine extends Thread {
        private final int puertoServidor;

        public HiloServidorEngine(int puerto) {
            this.puertoServidor = puerto;
        }

        @Override
        public void run() {
            try (ServerSocket servidor = new ServerSocket(puertoServidor);) {
                logAsync("Monitor a la escucha del Engine en el puerto local " + puertoServidor + "...");

                while (true) {
                    Socket socketEngine = servidor.accept(); // El Monitor espera indefinidamente hasta que se conecte el Engine
                    synchronized (WM_M.class) {
                        socketEngineActual = socketEngine; // Guardamos el socket del Engine
                        engineConectado = true;
                    }

                    logAsync("Conexión establecida con el Engine.");

                    // Si ya tenemos clave simétrica de Central, se la pasamos al Engine al conectar:
                    if (claveSimetricaWS != null && !claveSimetricaWS.isBlank()) {
                        enviarClaveAEngine(socketEngine, claveSimetricaWS);
                    }

                    mostrarEstado();
                    comprobarSalud(socketEngine); // Iniciamos la comprobación periódica del estado de salud

                    // Se cierra el socket (y se procesa la excepción, en caso de que la haya)
                    try {
                        socketEngine.close();
                    } catch (IOException e) { }

                    synchronized (WM_M.class) {
                        if (socketEngineActual == socketEngine) {
                            socketEngineActual = null;
                        }
                        engineConectado = false;
                    }

                    mostrarEstado();
                    logAsync("Engine desconectado. Esperando nueva conexión...");
                }

            } catch (Exception e) {
                logAsync("Fallo crítico en el Servidor del Monitor: " + e.getMessage());
                System.exit(1);
            }
        }

        private void actualizarAveria(boolean nuevaAveria) {
            if (averia == nuevaAveria) {
                return; // No se repite una notificación del mismo estado
            }

            averia = nuevaAveria;

            if (nuevaAveria) {
                notificarCentral(tramaAveria());
                logAsync("Se ha producido una avería en la WS. Esperando recuperación...");

            } else {
                notificarCentral(tramaRecuperacion());
                logAsync("La WS se ha recuperado de la avería.");
            }

            mostrarEstado();
        }

        private void comprobarSalud(Socket socketEngine) {
            try {
                socketEngine.setSoTimeout(2000); // Espera un máximo de dos segundos (aunque el Engine va a mandarle los mensajes cada segundo)
                int timeouts = 0; // Ayuda a que no se alerte de una avería al producirse un atraso anormal del mensaje de comprobación. Cuando valga más de uno, se notificará la avería

                // Manda información al Engine infinitamente:
                while (true) {
                    escribirSocket(socketEngine, tramaEstado()); // Manda un mensaje de comprobación de estado de salud
                    String respuesta = leerSocket(socketEngine);

                    // Si el Engine no responde, se sale del bucle para volver a conectarse con él
                    if (respuesta == null) {
                        actualizarAveria(true);
                        break;
                    }

                    // El mensaje de la comprobación de salud puede ser 'OK' o 'KO'
                    switch (respuesta) {
                        case "OK":
                            timeouts = 0;
                            actualizarAveria(false);
                            break;

                        case "KO":
                            timeouts = 0;
                            actualizarAveria(true);
                            break;

                        case "TIMEOUT": // En caso de que no responda pero la conexión siga abierta
                            timeouts++;
                            if (timeouts >= 2) { // No se tolera más de 1 timeout
                                actualizarAveria(true);
                            }
                            break;

                        default:
                            logAsync("Respuesta de salud desconocida: " + respuesta);
                            break;
                    }

                    Thread.sleep(1000); // Se comprueba cada segundo
                }

            } catch (Exception e) {
                logAsync("Se ha perdido la conexión con el Engine: " + e.getMessage());
                actualizarAveria(true);

            }
        }

        private void notificarCentral(String mensaje) {
            if (!autenticada || !enviarCentral(mensaje)) {
                logAsync("Sin conexión/autenticación con Central: el estado se sincronizará al reconectar.");
            }
        }
    }



    /**
     * Clase interna que permite la comunicación entre el Monitor y Central.
     * HiloCentral
     */
    static class HiloCentral extends Thread {
        @Override
        public void run() {
            while (true) {
                if (credencialWS == null || credencialWS.isBlank()) { // Si la credencial es inválida o no existe
                    autenticada = false;
                    logAsync("WS sin credencial registrada. Usa la opción de registro en WM_Registry desde el menú.");

                } else if (revocada) {
                    // Clave revocada: se espera a que el usuario se reautentique desde el menú (opción 3)

                } else if (conectarYAutenticarCentral()) {
                    if (averia) {
                        enviarCentral(tramaAveria()); // Si hay avería, hay que notificar a Central
                    }

                    escucharCentral(); // Mientras Central siga conectada, el hilo se quedará parado en esta función
                    desconectarCentral();
                    mostrarEstado();
                    logAsync("Se ha perdido la conexión con Central.");
                }

                try {
                    Thread.sleep(5000);

                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    break;
                }
            }
        }
    }



    /**
     * Se autentica en API_Central (POST /auth, HTTPS) para obtener la clave y después
     * se conecta con Central por socket enviando REGISTER.
     * @return booleano que indica el éxito de la conexión
     */
    private static boolean conectarYAutenticarCentral() {
        Socket socket = null;
        try {
            // 1) Autenticación por HTTPS en API_Central: la credencial y la clave solo viajan por aquí
            String claveRecibida = obtenerClaveDeApiCentral();
            if (claveRecibida == null) {
                synchronized (WM_M.class) {
                    autenticada = false;
                    claveSimetricaWS = null;
                }
                return false;
            }

            // 2) Conexión por socket normal con Central (por aquí ya no viaja nada secreto)
            socket = new Socket();
            socket.connect(new InetSocketAddress(ipCentral, puertoCentral), 5000);

            // Se crean los canales y se guardan. De esta forma es más fácil enviar y leer mensajes
            BufferedReader in = new BufferedReader(new InputStreamReader(socket.getInputStream(), StandardCharsets.UTF_8));
            PrintWriter out = new PrintWriter(new OutputStreamWriter(socket.getOutputStream(), StandardCharsets.UTF_8), true);

            out.println("REGISTER/" + idWS + "/" + ubicacion);

            socket.setSoTimeout(5000); // Tiempo máximo para la respuesta del registro
            String respuesta = in.readLine();
            socket.setSoTimeout(0); // Tras autenticarse, se quita el timeout

            if (respuesta == null) {
                throw new IOException("Central cerró la conexión durante la autenticación");
            }

            respuesta = respuesta.trim();

            if (respuesta.startsWith("OK")) {
                String nuevaClave = claveRecibida; // La clave nos la ha dado API_Central en el POST /auth

                boolean enviarEngine;
                Socket destinoEngine;

                synchronized (WM_M.class) {
                    socketCentral = socket;
                    entradaCentral = in;
                    salidaCentral = out;
                    centralConectada = true;
                    autenticada = true;

                    // Establecemos la clave simétrica:
                    if (!nuevaClave.isEmpty()) {
                        claveSimetricaWS = nuevaClave;
                    }

                    // Si todo es correcto, se envía la clave al Engine conectado:
                    enviarEngine = engineConectado
                            && socketEngineActual != null
                            && !socketEngineActual.isClosed()
                            && claveSimetricaWS != null
                            && !claveSimetricaWS.isBlank();

                    destinoEngine = socketEngineActual;
                }

                logAsync("Autenticación correcta en Central. Clave simétrica actualizada.");

                // Si el Engine está conectado, se le envía la clave simétrica:
                if (enviarEngine) {
                    enviarClaveAEngine(destinoEngine, claveSimetricaWS);
                    logAsync("Clave simétrica enviada al Engine conectado.");
                }

                mostrarEstado();
                return true;

            } else {
                synchronized (WM_M.class) {
                    autenticada = false;
                    claveSimetricaWS = null;
                }

                logAsync("Central ha denegado la autenticación (" + respuesta + "). Revisa registro/credencial.");
                socket.close();
                return false;
            }

        } catch (Exception e) {
            synchronized (WM_M.class) {
                autenticada = false;
                centralConectada = false;
            }

            logAsync("No se ha podido conectar/autenticar con Central: " + e.getMessage());

            try {
                if (socket != null) socket.close();
            } catch (IOException ex) {}

            return false;
        }
    }



    /**
     * Envía a Central la trama pasada por parámetro,
     * @param trama
     * @return booleano que determina si se ha enviado la trama con éxito o no
     */
    private static synchronized boolean enviarCentral(String trama) {
        if (!centralConectada || !autenticada || salidaCentral == null) {
            return false;
        }

        salidaCentral.println(trama);
        if (salidaCentral.checkError()) { // En caso de error, se desconecta la conexión con Central
            desconectarCentral();
            return false;
        }

        return true;
    }



    /**
     * Escucha el socket de central para recibir los mensajes
     */
    private static void escucharCentral() {
        try {
            String linea;
            while (entradaCentral != null && (linea = entradaCentral.readLine()) != null) {
                linea = linea.trim();
                if (linea.isEmpty()) continue;

                // Si Central revoca la clave, invalidamos sesión y obligamos a que se reautentique la estación desde el menú
                if (linea.equalsIgnoreCase("KEY_REVOKED") || linea.startsWith("REVOKE")) {
                    claveSimetricaWS = null;
                    autenticada = false;
                    revocada = true;
                    logAsync("¡ALERTA! Central ha revocado la clave de " + idWS + ". Usa 'Reautenticar en Central' en el menú.");
                    mostrarEstado();
                    break;
                }

                // Si manda cualquier otra cosa que no empiece por OK, se mostrará por pantalla:
                if (!linea.startsWith("OK")) {
                    logAsync("[Central] " + linea);
                }
            }

        } catch (IOException e) {} // Si lanza una excepción, deja de escuchar
    }



    /**
     * Descanecta la conexión con Central
     */
    private static synchronized void desconectarCentral() {
        centralConectada = false;
        autenticada = false;
        salidaCentral = null;
        try {
            if (socketCentral != null) socketCentral.close();
        } catch (IOException e) {}
    }



    /**
     * Se autentica en API_Central con POST /auth (HTTPS) enviando id, ubicación y credencial.
     * @return la clave simétrica de la estación, o null si la autenticación falla
     */
    private static String obtenerClaveDeApiCentral() {
        if (apiCentralUrl == null || apiCentralUrl.isBlank()) {
            logAsync("Error: API_CENTRAL_URL no está configurada.");
            return null;
        }
        if (credencialWS == null || credencialWS.isBlank()) {
            logAsync("No hay credencial: registra primero la WS en Registry.");
            return null;
        }
        String baseUrl = apiCentralUrl.endsWith("/") ? apiCentralUrl.substring(0, apiCentralUrl.length() - 1) : apiCentralUrl;
        String json = String.format("{\"ws_id\":\"%s\",\"ubicacion\":\"%s\",\"credencial\":\"%s\"}",
                escaparJson(idWS), escaparJson(ubicacion), escaparJson(credencialWS));
        try {
            HttpClient client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();
            HttpRequest request = HttpRequest.newBuilder()
                    .uri(URI.create(baseUrl + "/auth"))
                    .timeout(Duration.ofSeconds(10))
                    .header("Content-Type", "application/json; charset=UTF-8")
                    .POST(HttpRequest.BodyPublishers.ofString(json, StandardCharsets.UTF_8))
                    .build();
            HttpResponse<String> response = client.send(request, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
            String body = response.body() != null ? response.body() : "";

            if (response.statusCode() == 200) {
                String clave = extraerCampoJson(body, "clave");
                if (clave == null || clave.isBlank()) {
                    logAsync("API_Central ha respondido sin clave: " + body);
                    return null;
                }
                return clave.trim();
            } else if (response.statusCode() == 401) {
                logAsync("API_Central ha denegado la autenticación. Revisa registro/credencial.");
            } else {
                logAsync("Error al autenticar en API_Central. Código: " + response.statusCode() + ". Respuesta: " + body);
            }
        } catch (Exception e) {
            logAsync("No se ha podido contactar con API_Central: " + e.getMessage());
        }
        return null;
    }



    /**
     * Registra la WS solicitando el alta en Registry.
     */
    private static void registrarEnRegistry() {
        // Si la URL de registro no está configurada, no se puede registrar la WS:
        if (registryUrl == null || registryUrl.isBlank()) {
            logAsync("Error: REGISTRY_URL no está configurada.");
            return;
        }

        String baseUrl = registryUrl.endsWith("/") ? registryUrl.substring(0, registryUrl.length() - 1) : registryUrl; // Se le quita la barra final si la hay
        String endpoint = baseUrl + "/ws"; // Endpoint de registro

        String json = String.format("{\"ws_id\":\"%s\",\"ubicacion\":\"%s\"}", escaparJson(idWS), escaparJson(ubicacion)); // Construimos el JSON de la petición

        logAsync("Solicitando alta de " + idWS + " (" + ubicacion + ") en " + registryUrl + " ...");

        try {
            HttpClient client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build(); // Cliente HTTP con timeout de 5 segundos

            // Construimos la petición POST con el JSON
            HttpRequest request = HttpRequest.newBuilder()
                    .uri(URI.create(endpoint))
                    .timeout(Duration.ofSeconds(10))
                    .header("Content-Type", "application/json; charset=UTF-8")
                    .POST(HttpRequest.BodyPublishers.ofString(json, StandardCharsets.UTF_8))
                    .build();

            // Obtenemos la respuesta tras enviar la petición
            HttpResponse<String> response = client.send(request, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
            int status = response.statusCode(); // Obtenemos el código de estado de la respuesta

            String body = response.body() != null ? response.body() : ""; // Obtenemos el cuerpo de la respuesta

            if (status == 201) { // 201: se ha registrado correctamente
                String credencial = extraerCampoJson(body, "credencial"); // Se obtiene la credencial

                if (credencial == null || credencial.isBlank()) {
                    logAsync("Alta recibida pero sin campo 'credencial' en la respuesta: " + body + ". Código: " + status + ".");
                    return;
                }

                guardarCredencialLocal(credencial.trim()); // Guardamos la credencial localmente
                logAsync("WS registrada correctamente en Registry. Credencial guardada.");
                mostrarEstado();

            } else if (status == 409) { // 409: la WS ya estaba registrada
                logAsync(idWS + " ya estaba registrada en Registry. Código: " + status + ".");

            } else if (status == 400) { // 400: error en la petición
                logAsync("Error al registrar en Registry. Código: " + status + ". Respuesta: " + body);

            } else {
                logAsync("Error inesperado al registrar en Registry. Código: " + status + ". Respuesta: " + body);
            }

        } catch (Exception e) {
            logAsync("Fallo de comunicación con Registry: " + e.getMessage());
        }
    }



    /**
     * Da de baja a la WS en el Registry.
     */
    private static void darDeBajaEnRegistry() {
        // Por si la WS no tiene credencial en primer lugar:
        if (credencialWS == null || credencialWS.isBlank()) {
            logAsync("No hay credencial almacenada para dar de baja " + idWS + ".");
            return;
        }

        // Por si la URL de registro no está configurada:
        if (registryUrl == null || registryUrl.isBlank()) {
            logAsync("Error: REGISTRY_URL no está configurada.");
            return;
        }

        String baseUrl = registryUrl.endsWith("/") ? registryUrl.substring(0, registryUrl.length() - 1) : registryUrl; // Se le quita la barra final si la hay
        String endpoint = baseUrl + "/ws/" + idWS; // Endpoint de baja

        logAsync("Solicitando baja de " + idWS + " en " + endpoint + " ...");

        try {
            HttpClient client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build(); // Cliente HTTP con timeout de 5 segundos

            // Construimos la petición DELETE con la credencial en el header
            HttpRequest request = HttpRequest.newBuilder()
                    .uri(URI.create(endpoint))
                    .timeout(Duration.ofSeconds(10))
                    .header("X-WS-Credencial", credencialWS.trim())
                    .DELETE()
                    .build();

            // Obtenemos la respuesta tras enviar la petición
            HttpResponse<String> response = client.send(request, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
            int status = response.statusCode(); // Obtenemos el código de estado de la respuesta

            String body = response.body() != null ? response.body() : ""; // Obtenemos el cuerpo de la respuesta

            if (status == 200) { // 200: se ha dado de baja correctamente
                guardarCredencialLocal(null); // Borramos la credencial localmente
                logAsync("WS dada de baja correctamente en Registry. Credencial eliminada.");
                mostrarEstado();

            } else if (status == 404) { // 404: la WS no estaba registrada
                logAsync(idWS + " no estaba registrada en Registry o ya estaba dada de baja. Código: " + status + ".");

            } else if (status == 401) { // 401: credencial inválida
                logAsync("Credencial inválida al dar de baja en Registry. Código: " + status + ". Respuesta: " + body);

            } else {
                logAsync("Error inesperado al dar de baja en Registry. Código: " + status + ". Respuesta: " + body);
            }

        } catch (Exception e) {
            logAsync("Fallo de comunicación con Registry: " + e.getMessage());
        }
    }



    /**
     * Solicita la autenticación en Central. Sirve, también, para reautenticar en caso de fallo.
     */
    private static void autenticacionCentral() {
        // No se puede autenticar una WS sin credencial:
        if (credencialWS == null || credencialWS.isBlank()) {
            logAsync("No puedes autenticarte sin credencial. Registra primero la WS en Registry.");
            return;
        }

        logAsync("Solicitando autenticación en Central...");
        revocada = false;
        desconectarCentral(); // El hilo de Central se reconecta y se autentica solo en unos segundos
    }



    /**
     * Devuelve dónde se guarda la credencial. La carpeta se elige con la variable CRED_DIR (en Docker es un volumen,
     * así la credencial no se pierde aunque se borre el contenedor). Si no está definida, se usa la carpeta actual.
     */
    private static Path rutaCredencial() throws IOException {
        Path carpeta = Paths.get(System.getenv().getOrDefault("CRED_DIR", "."));
        Files.createDirectories(carpeta);
        return carpeta.resolve("credencial_" + idWS + ".txt");
    }



    /**
     * Guarda la credencial enviada por Registry para la WS.
     * @param credencial
     */
    private static void guardarCredencialLocal(String credencial) {
        credencialWS = credencial;
        registrada = (credencial != null && !credencial.isBlank());

        try {
            Path ruta = rutaCredencial(); // Guardamos la ruta del fichero donde se almacena

            if (registrada) {
                Files.writeString(ruta, credencialWS, StandardCharsets.UTF_8);

            } else {
                Files.deleteIfExists(ruta); // Si registrada es false, se elimina el archivo de la credencial
            }

        } catch (IOException e) {
            logAsync("Error al guardar/borrar credencial local: " + e.getMessage());
        }
    }



    /**
     * Carga la credencial almacenada en el fichero txt.
     */
    private static void cargarCredencialLocal() {
        try {
            Path ruta = rutaCredencial();

            if (Files.exists(ruta)) {
                String credencialLeida = Files.readString(ruta, StandardCharsets.UTF_8).trim();
                if (!credencialLeida.isEmpty()) {
                    credencialWS = credencialLeida;
                    registrada = true;
                }
            }

        } catch (IOException e) {
            logAsync("No se pudo leer la credencial local previa: " + e.getMessage());
        }
    }



    /**
     * Envía la credencial obtenida al Engine
     */
    private static void enviarClaveAEngine(Socket socketEngine, String clave) {
        // FALTA: Acordar el formato de mensaje Monitor -> Engine para entregar la clave simétrica
        // (por ejemplo: "KEY|" + clave) y cifrar/descifrar mensajes Engine <-> Central con AES-GCM.
        escribirSocket(socketEngine, "KEY|" + clave);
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
     * Muestra el título.
     */
    private static void mostrarTitulo() {
        System.out.println("+---------------------------------------+");
        System.out.println("|       WATERING STATION: MONITOR       |");
        System.out.println("+---------------------------------------+");
        System.out.println("ID: " + idWS);
        System.out.println("----------------------------------------");
    }



    /**
     * Muestra las opciones del menú.
     */
    private static void mostrarOpcionesMenu() {
        System.out.println("1. Registrar WS en Registry");
        System.out.println("2. Dar de baja WS en Registry");
        System.out.println("3. Autenticar / Reautenticar en Central");
        System.out.println("4. Ver estado completo de la WS y claves");
        System.out.println("5. Salir");
        System.out.print("Elige una opción: ");
    }



    /**
     * Muestra el completo llamando a mostrarEstado.
     */
    private static void mostrarMenu() {
        mostrarEstado(true);
    }



    /**
     * LLeva a cabo el manejo de las opciones del menú.
     */
    private static void ejecutarBucleMenu() {
        Scanner scanner = new Scanner(System.in);
        while (true) {
            menuActivo = true;
            mostrarEstado(true);
            String opcion = scanner.nextLine().trim();
            menuActivo = false;

            switch (opcion) {
                case "1":
                    registrarEnRegistry();
                    break;
                case "2":
                    darDeBajaEnRegistry();
                    break;
                case "3":
                    autenticacionCentral();
                    break;
                case "4":
                    mostrarEstado(true);
                    break;
                case "5":
                    logAsync("Cerrando Monitor...");
                    desconectarCentral();
                    System.exit(0);
                    break;
                default:
                    System.out.println("Opción inválida.");
                    break;
            }

            try {
                Thread.sleep(300);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
        }
    }



    /**
     * Procedimiento que marca los mensajes que aparezcan cuando está el menú en marcha como "Avisos"
     * @param mensaje
     */
    private static synchronized void logAsync(String mensaje) {
        if (menuActivo) {
            System.out.println("\n[AVISO] " + mensaje);
        } else {
            System.out.println(mensaje);
        }
    }



    /**
     * Funcioones que muestran el estado de la WS en el monitor
     */
    private static synchronized void mostrarEstado() {
        mostrarEstado(false);
    }

    private static synchronized void mostrarEstado(boolean forzar) {
        String firmaActual = idWS + "|" + ubicacion + "|" + registryUrl + "|"
                + registrada + "|" + centralConectada + "|" + autenticada + "|"
                + revocada + "|" + averia + "|" + engineConectado + "|"
                + (claveSimetricaWS != null ? claveSimetricaWS : "");

        if (!forzar && firmaActual.equals(ultimaFirmaEstado)) {
            return;
        }
        ultimaFirmaEstado = firmaActual;

        String estado = averia ? "\u001B[31mAVERIADA\u001B[0m" : "\u001B[32mDISPONIBLE\u001B[0m";
        String keyPreview = (claveSimetricaWS == null || claveSimetricaWS.isBlank())
                ? "NO ASIGNADA"
                : ("ACTIVA (" + claveSimetricaWS.substring(0, Math.min(6, claveSimetricaWS.length())) + "...)");

        clear();
        mostrarTitulo();

        System.out.println("-----------------------------------------");
        System.out.println(" WS " + idWS + " (" + ubicacion + ")");
        System.out.println(" Registry : " + registryUrl + " | Registrada: " + (registrada ? "SÍ" : "NO"));
        System.out.println(" Central  : " + (centralConectada ? "CONECTADA" : "SIN CONEXIÓN") + " | Autenticada: " + (autenticada ? "SÍ" : "NO"));
        System.out.println(" Clave Sim: " + keyPreview);
        System.out.println(" Engine   : " + (engineConectado ? "CONECTADO" : "NO CONECTADO"));
        System.out.println(" Estado   : " + estado);
        System.out.println("-----------------------------------------");

        if (menuActivo) {
            mostrarOpcionesMenu();
        }
    }



    /**
     * Función que limpia la pantalla de la consola
     */
    private static void clear() {
        System.out.print("\033[H\033[2J");
        System.out.flush();
    }



    /**
     * Procedimiento que muestra mensajes de iniciación del programa.
     */
    private static void iniciarMonitor() {
        try {
            logAsync("Iniciando el monitor...");
            Thread.sleep(2000);
        } catch (InterruptedException e) {
            logAsync("Fallo al iniciar la aplicación: " + e.getMessage());
        }
    }



    /**
     * Función que lee la información procedente del socket.
     * @param socket
     * @return datos
     */
    private static String leerSocket(Socket socket) {
        try {
            InputStream aux = socket.getInputStream();
            DataInputStream flujo = new DataInputStream(aux);
            return flujo.readUTF();

        } catch (SocketTimeoutException e) {
            return "TIMEOUT";

        } catch (Exception e) {
            logAsync("Ha fallado la conexión con el Engine: " + e.getMessage());
            return null;
        }
    }



    /**
     * Método que escribe la información dentro del socket.
     * @param socket
     * @param datos
     */
    private static void escribirSocket(Socket socket, String datos) {
        try {
            OutputStream aux = socket.getOutputStream();
            DataOutputStream flujo = new DataOutputStream(aux);
            flujo.writeUTF(datos);

        } catch (Exception e) {
            logAsync("Ha fallado la conexión con el Engine: " + e.getMessage());
        }
    }



    public static void main(String[] args) {
        // Si los argumentos son incorrectos:
        if (args.length < 5) {
            System.out.println("Uso: $./WM_WS_M puerto_servidor ip_central puerto_central id_ws ubicacion [registry_url] [api_central_url]");
            System.exit(1);
        }

        // Guardamos la información:
        int puertoServidor = Integer.parseInt(args[0]);
        ipCentral = args[1];
        puertoCentral = Integer.parseInt(args[2]);
        idWS = args[3];
        ubicacion = args[4];
        registryUrl = (args.length >= 6) ? args[5] : System.getenv().getOrDefault("REGISTRY_URL", "https://localhost:8443"); // Si se especifica la URL de registro, se almacena
        apiCentralUrl = (args.length >= 7) ? args[6] : System.getenv().getOrDefault("API_CENTRAL_URL", "http://localhost:8081"); // URL de API_Central para /auth

        clear();
        iniciarMonitor();
        clear();

        cargarCredencialLocal();

        // Conexión con Central:
        HiloCentral hiloCentral = new HiloCentral();
        hiloCentral.setDaemon(true);
        hiloCentral.start();

        // Conexión con el Engine:
        HiloServidorEngine hiloEngine = new HiloServidorEngine(puertoServidor);
        hiloEngine.setDaemon(true);
        hiloEngine.start();

        ejecutarBucleMenu(); // Menú
    }
}