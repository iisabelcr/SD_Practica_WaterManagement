package UA_SD.WM_Registry;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.SecureRandom;
import java.time.Instant;
import java.time.format.DateTimeFormatter;
import java.util.Base64;
import java.util.HexFormat;

/**
 * Clase que representa una estación de riego dentro de WM_Registry.
 * RegistroEstacion
 */
public class RegistroEstacion {
    // Atributos de la clase:
    private final String idWS;
    private String ubicacion;
    private final String fechaAlta; // Cuándo se dió de alta
    private final String credencialHash;
    private boolean activa;

    /**
     * Constructor sobrecargado.
     * @param idWS
     * @param ubicacion
     * @param fechaAlta
     * @param credencialHash
     * @param activa
     */
    private RegistroEstacion(String idWS, String ubicacion, String fechaAlta, String credencialHash, boolean activa) {
        this.idWS = idWS;
        this.ubicacion = ubicacion;
        this.fechaAlta = fechaAlta;
        this.credencialHash = credencialHash;
        this.activa = activa;
    }

    /**
     * Genera un registro de una estación y una credencial en claro a través de la clase interna inmutable "ResultadoCreacion".
     * @param idWS
     * @param ubicacion
     * @return ResultadoCreacion
     */
    public static ResultadoCreacion crearNueva(String idWS, String ubicacion) {
        // Genera la credencial aleatoria segura:
        byte[] bytesAleatorios = new byte[24];
        new SecureRandom().nextBytes(bytesAleatorios);
        String credencialEnClaro = Base64.getEncoder().encodeToString(bytesAleatorios);

        // Calcula la fecha de alta en formato ISO:
        String fechaIso = DateTimeFormatter.ISO_INSTANT.format(Instant.now());

        // Crea el objeto RegistroEstacion:
        RegistroEstacion estacion = new RegistroEstacion(idWS, ubicacion, fechaIso, sha256(credencialEnClaro), true);

        // Devuelve el objeto junto a la credencial en claro:
        return new ResultadoCreacion(estacion, credencialEnClaro);
    }

    /**
     * Calcula el hash de la credencial recibida y la compara con la guardada para ver si coinciden o no.
     * @param credencialCandidata
     * @return si las credenciales son iguales o no.
     */
    public boolean coincideCredencial(String credencialCandidata) {
        // Si la credencial es inválida, devuelve false directamente:
        if (credencialCandidata == null || credencialCandidata.isBlank()) {
            return false;
        }

        return MessageDigest.isEqual(credencialHash.getBytes(StandardCharsets.UTF_8), sha256(credencialCandidata).getBytes(StandardCharsets.UTF_8));
    }

    /**
     * Transforma un texto en su hash hexadecimal SHA-256 para no almacenar credenciales en texto plano.
     * @param valor
     * @return
     */
    public static String sha256(String valor) {
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            byte[] digest = md.digest(valor.getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(digest);

        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 no disponible", e);
        }
    }

    // Función para reconstruir un objeto RegistroEstacion a partir de los datos obtenidos en la BD:
    public static RegistroEstacion reconstruir(String wsId, String ubicacion, String fechaAlta, String credencialHash, boolean activa) {
        return new RegistroEstacion(wsId, ubicacion, fechaAlta, credencialHash, activa);
    }

    // Algunos getters, setters y funciones simples necesarias para la BD:
    public String getIdWS() { return idWS; }
    public String getUbicacion() { return ubicacion; }
    public void setUbicacion(String ubicacion) { this.ubicacion = ubicacion; }
    public String getFechaAlta() { return fechaAlta; }
    public String getCredencialHash() { return credencialHash; }
    public boolean isActiva() { return activa; }
    public void setActiva(boolean activa) { this.activa = activa; }

    /**
     * Clase interna inmutable que crea un objeto a través de un registro de estación y su credencial en claro.
     * ResultadoCreacion
     * @param estacion
     * @param credencialEnClaro
     */
    public record ResultadoCreacion(RegistroEstacion estacion, String credencialEnClaro) {}
}
