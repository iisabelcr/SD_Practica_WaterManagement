package UA_SD.WM_Registry;

import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;

/**
 * Clase que gestiona la conexión y la inicialización de la base de datos SQLite para el registro de estaciones.
 * DatabaseRegistry
 */
public class DatabaseRegistry {
    // Ruta de la base de datos en SQLite. Si no existe, SQLite la crea automáticamente al intentar conectarse:
    private static final String DB_PATH = System.getenv().getOrDefault("REGISTRY_DB_PATH", "/data/wm_registry.db");
    private static final String DB_URL = "jdbc:sqlite:" + DB_PATH;

    /**
     * Establece una conexión con la base de datos SQLite.
     * @return Una conexión a la base de datos.
     * @throws SQLException Si ocurre un error al intentar conectarse a la base de datos.
     */
    public static Connection connect() throws SQLException {
        try {
            Path parent = Path.of(DB_PATH).getParent();
            if (parent != null) {
                Files.createDirectories(parent);
            }

        } catch (Exception e) {
            System.err.println("[BD Registry] No se pudo crear el directorio de la BD: " + e.getMessage());
        }
        
        return DriverManager.getConnection(DB_URL);
    }

    /**
     * Inicializa la base de datos creando la tabla de registros si no existe.
     */
    public static void initDatabase() {
        // Tabla para almacenar los registros de las estaciones:
        String sqlRegistros = """
            CREATE TABLE IF NOT EXISTS registros (
                ws_id TEXT PRIMARY KEY,
                ubicacion TEXT NOT NULL,
                fecha_alta TEXT NOT NULL,
                credencial_hash TEXT NOT NULL,
                activa INTEGER NOT NULL DEFAULT 1
            );
            """;

        try (Connection conn = connect();
            Statement stmt = conn.createStatement()) {
            stmt.execute(sqlRegistros);
            System.out.println("[BD Registry] Base de datos SQLite inicializada correctamente.");
        } catch (SQLException e) {
            System.err.println("[BD Registry] Error inicializando BD: " + e.getMessage());
        }
    }

    /**
     * Guarda o actualiza la información del registro de una estación en la base de datos.
     * @param estacion
     * @param credencialHash
     */
    public static synchronized void guardarEstacion(RegistroEstacion estacion, String credencialHash) {
        String sql = "INSERT OR REPLACE INTO registros (ws_id, ubicacion, fecha_alta, credencial_hash, activa) VALUES (?, ?, ?, ?, ?)";

        // Se intenta establecer la conexión y ejecutar la sentencia SQL para guardar la estación en la base de datos:
        try (Connection conn = connect(); PreparedStatement pstmt = conn.prepareStatement(sql)) {
            pstmt.setString(1, estacion.getIdWS());
            pstmt.setString(2, estacion.getUbicacion());
            pstmt.setString(3, estacion.getFechaAlta());
            pstmt.setString(4, credencialHash);
            pstmt.setInt(5, estacion.isActiva() ? 1 : 0);
            pstmt.executeUpdate();

        } catch (SQLException e) {
            System.err.println("[BD Registry Error] Error guardando estación " + estacion.getIdWS() + ": " + e.getMessage());
        }
    }

    /**
     * Obtiene la información de una estación de la base de datos a partir de su ID.
     * @param wsId
     * @return Un objeto RegistroEstacion con la información de la estación, o null si no se encuentra.
     */
    public static synchronized RegistroEstacion obtenerEstacion(String wsId) {
        String sql = "SELECT ws_id, ubicacion, fecha_alta, credencial_hash, activa FROM registros WHERE ws_id = ?";

        // Se intenta establecer la conexión y ejecutar la sentencia SQL para obtener la estación de la base de datos:
        try (Connection conn = connect(); PreparedStatement pstmt = conn.prepareStatement(sql)) {
            pstmt.setString(1, wsId); // Guardamos el ID

            // Se recorre el registro obtenido y se reconstruye el objeto:
            try (ResultSet rs = pstmt.executeQuery()) {
                if (rs.next()) {
                    return RegistroEstacion.reconstruir(rs.getString("ws_id"), rs.getString("ubicacion"), rs.getString("fecha_alta"), rs.getString("credencial_hash"), rs.getInt("activa") == 1);
                }
            }

        } catch (SQLException e) {
            System.err.println("[BD Registry Error] Error obteniendo estación " + wsId + ": " + e.getMessage());
        }

        return null;
    }

    /**
     * Obtiene una lista con todos los registros de estaciones almacenados en la BD.
     * @return lista de registros de estaciones.
     */
    public static synchronized List<RegistroEstacion> listarEstaciones() {
        List<RegistroEstacion> lista = new ArrayList<>(); // Se construye la lista que almacenará los registros
        String sql = "SELECT ws_id, ubicacion, fecha_alta, credencial_hash, activa FROM estaciones_registro";

        // Se intenta establecer la conexión y ejecutar la sentencia SQL para obtener todas las estaciones de la base de datos:
        try (Connection conn = connect(); Statement stmt = conn.createStatement(); ResultSet rs = stmt.executeQuery(sql)) {
            while (rs.next()) {
                // Se reconstruye cada objeto:
                lista.add(RegistroEstacion.reconstruir(
                        rs.getString("ws_id"),
                        rs.getString("ubicacion"),
                        rs.getString("fecha_alta"),
                        rs.getString("credencial_hash"),
                        rs.getInt("activa") == 1
                ));
            }

        } catch (SQLException e) {
            System.err.println("[BD Registry Error] Error listando estaciones: " + e.getMessage());
        }

        return lista;
    }

    /**
     * Marca una estación como inactiva en la base de datos, sin eliminar su registro.
     * @param wsId
     */
    public static synchronized void marcarBaja(String wsId) {
        String sql = "UPDATE estaciones_registro SET activa = 0 WHERE ws_id = ?";

        // Se intenta establecer la conexión y ejecutar la sentencia SQL para marcar la estación como inactiva:
        try (Connection conn = connect(); PreparedStatement pstmt = conn.prepareStatement(sql)) {
            pstmt.setString(1, wsId);
            pstmt.executeUpdate();
        } catch (SQLException e) {
            System.err.println("[BD Registry Error] Error marcando baja de " + wsId + ": " + e.getMessage());
        }
    }
}
