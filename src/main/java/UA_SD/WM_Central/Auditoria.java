package UA_SD.WM_Central;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import com.google.gson.JsonObject;

import java.io.BufferedWriter;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

public class Auditoria {
    private static final String FICHERO = System.getenv().getOrDefault("AUDIT_PATH", "auditoria.log");
    //Escribe una linea JSON en el fichero de auditoria con la fecha ,el origen ,quien ,IP ,acción y el detalle.Es sincronizada porque la usan varios hilos
    public static synchronized void log(String quien, String ip, String accion, String detalle){
        Path ruta = Path.of(FICHERO);
        JsonObject nuevoJson = new JsonObject();
        nuevoJson.addProperty("fecha", Instant.now().toString());
        nuevoJson.addProperty("origen", "CENTRAL");
        nuevoJson.addProperty("quien", quien );
        nuevoJson.addProperty("ip", ip);
        nuevoJson.addProperty("accion", accion);
        nuevoJson.addProperty("detalle", detalle);
        String jsonTexto = nuevoJson.toString();
        try (BufferedWriter writer = Files.newBufferedWriter(
                ruta,
                StandardCharsets.UTF_8,
                StandardOpenOption.CREATE,
                StandardOpenOption.APPEND)) {

            writer.write(jsonTexto);
            writer.newLine();
            System.out.println("[AUDIT] " + jsonTexto);

        } catch (IOException e) {
            System.err.println("Error al abrir o escribir en el fichero: " + e.getMessage());
        }
    }
    //Este metodo se lo pregunte a la ia como hacerlo
    //Devuelve las ultimas N lineas del log ,van de las mas nuevas a las mas antigua.
    public static ArrayList<String> leerUltimos(int n){
        ArrayList<String> resultado = new ArrayList<>();
        Path ruta = Path.of(FICHERO);
        if (!Files.exists(ruta)) {
            return resultado;
        }
        else {
            try {
                List<String> todas = Files.readAllLines(ruta, StandardCharsets.UTF_8);
                for (int i = todas.size() - 1; i >= Math.max(0, todas.size() - n); i--) {
                    resultado.add(todas.get(i));
                }
            } catch (IOException e) {
                System.err.println("No se pudo leer la auditoría: " + e.getMessage());
            }
        }
        return resultado;
    }
}

