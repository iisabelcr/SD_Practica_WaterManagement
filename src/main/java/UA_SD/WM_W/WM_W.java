package UA_SD.WM_W;
import UA_SD.MODELAJEDATOS.Estacion;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;

import java.net.*;
import java.net.http.HttpClient;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Map;
import java.util.Scanner;
import java.util.concurrent.ConcurrentHashMap;
import java.net.URI;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
public class WM_W {
    private static Estacion estaciones;
    private static ConcurrentHashMap<String,String> mapa=new ConcurrentHashMap<>();
    private static HttpClient cliente = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();
    private static String apikEY;
    private static String  urlCentral;
    //Son static ya que no se crea ningun objeto WM_W
    //El mapa es concurrent porque lo usan a la vez en el menu
    //Las opciones 2 y 3 del menu lo que hacen es añadir,cambiar o quitar la ciudad de una estacion en el mapa pero sin tener que reiniciarr el sistema
    private static int mostrarMenu(Scanner sc){
        boolean no_valida=true;
        int opcion=0;
        while(no_valida){
            System.out.println("========================================");
            System.out.println("========================================");
            System.out.println("Opción 1: Ver estaciones ");
            System.out.println("Opción 2: Añadir o cambiar");
            System.out.println("Opción 3: Quitar estación");
            System.out.println("Opción 4: Cerrar WM_W");
            System.out.println("========================================");
            try {
                opcion = Integer.parseInt(sc.nextLine().trim());
            } catch (NumberFormatException e) {
                System.out.println("Debe ser un número");
                continue;
            }
            if(opcion>=1 && opcion <=4){
                no_valida=false;
            }
        }
        return opcion;
    }
    //Loq eu hace esta funcion es mostrar que ciudad tiee asignada cada estacion
    private static void verEstaciones(){
        if(mapa.isEmpty()){
            System.out.println("No existen estaciones apuntadas");
            return;
        }
        System.out.println("ESTACION | CIUDAD ");
        mapa.forEach((clave,valor)->
            System.out.println(clave + " | " + valor)
        );
    }
    //Lo que hace esta funcion es pedir a openwather el tiempo de una ciudad y dependiendo del tiempo devolvera un estado
    //puede ser una alerta que puede ser por helada o por lluvia,o ok con su temperatura.
    private static JsonObject consultarClima(String ciudad){
        JsonObject nuevoJson = new JsonObject();
        try{
            String url = "https://api.openweathermap.org/data/2.5/weather?q="
                    + URLEncoder.encode(ciudad, StandardCharsets.UTF_8) + "&appid=" + apikEY + "&units=metric";
            HttpRequest request = HttpRequest.newBuilder().uri(URI.create(url)).GET().build();
            HttpResponse<String> response = cliente.send(request, HttpResponse.BodyHandlers.ofString());
            if(response.statusCode()!=200){
                System.out.println("Error con " + ciudad + ": código " + response.statusCode());
                return null;
            }
            String body = response.body();
            JsonObject obj = JsonParser.parseString(body).getAsJsonObject();
            double temp=obj.getAsJsonObject("main").get("temp").getAsDouble();
            // cielo = obj → "weather" → [0] → "main" (texto)
            String cielo = obj.getAsJsonArray("weather").get(0).getAsJsonObject().get("main").getAsString();
            String estado;
            String motivo;
            if(temp<0){
                estado="ALERTA";
                motivo="HELADA";
            }
            else if(cielo.equalsIgnoreCase("Rain")
                    || cielo.equalsIgnoreCase("Drizzle")
                    || cielo.equalsIgnoreCase("Thunderstorm")){
                estado="ALERTA";
                motivo="LLUVIA";
            }
            else{
                estado="OK";
                motivo=null;
            }
            nuevoJson.addProperty("estado", estado);
            nuevoJson.addProperty("motivo", motivo);
            nuevoJson.addProperty("temp", temp);
            nuevoJson.addProperty("ciudad", ciudad);
            return nuevoJson;
        }catch(Exception e){
            System.out.println("No se pudo consultar" + ciudad);
            return null;

        }
    }
    //Es un hilo que cada 4 segundos se consulta el tiempo de todas las estaciones y se lo envia a la central
    public static void HiloClima(){
        Thread HiloClimaxd = new Thread(new Runnable() {
            @Override
            public void run() {
                while(true){
                    for (Map.Entry<String, String> i : mapa.entrySet()) {
                        String clave = i.getKey();
                        String valor = i.getValue();

                        JsonObject clima = consultarClima(valor);
                        if (clima == null) {
                            continue;                       // pasa a la siguiente estación
                        }
                        System.out.println(clave + " (" + valor + ") "
                                + clima.get("temp").getAsDouble() + " ºC -> "
                                + clima.get("estado").getAsString());
                        notificarCentral(clave,clima);

                    }
                    try {
                        Thread.sleep(10000);                 // cada 4 segundos
                    } catch (InterruptedException ex) {
                        return;
                    }
                }
            }
        });
        HiloClimaxd.start();
    }
    //Lo que hace es enviar el estado del tiempo de una estacion a la API_Central. Si la central no responde,sigue funcionando.
    private static void notificarCentral(String ws,JsonObject clima){
        try{
            String url= urlCentral+"/ws/"+ ws + "/clima";
            HttpRequest request = HttpRequest.newBuilder().uri(URI.create(url)).header("Content-Type", "application/json").PUT(HttpRequest.BodyPublishers.ofString(clima.toString())).build();
            HttpResponse<String> response = cliente.send(request, HttpResponse.BodyHandlers.ofString());
            if(response.statusCode()==404){
                System.out.println("no conoce " + ws);
            }
            else if(response.statusCode()!=404 && response.statusCode()!=200){
                System.out.println("API_Central respondió " +response.statusCode());
            }

        }catch(Exception e){
            System.out.println("API_Central no disponible");
        }
    }
    //Lo que hace esta función es leer la url del api_central que viene a ser el argumento
    //luego la api key del openweather que es una variable de entorno,luego arranca el hilo
    // del clima y muestra el menu
    public static void main(String[] args){
        if(args.length<1){
            System.out.println("Uso: WM_W url_api_central");
            System.exit(1);
        }
        urlCentral=args[0];
        //Hay que poner lo de la variable de entorno pero no se como iria
        apikEY = System.getenv("OPENWEATHER_API_KEY");
        if (apikEY == null || apikEY.isBlank()) {
            System.out.println("Falta la variable de entorno OPENWEATHER_API_KEY");
            System.exit(1);
        }
        Scanner sc = new Scanner(System.in);
        HiloClima();
        while(true){
            int opcion= mostrarMenu(sc);
            if(opcion==1){
                verEstaciones();
            }
            else if(opcion==2){
                System.out.println("Añade el id");
                String id = sc.nextLine().trim().toUpperCase();
                if(id.isEmpty()){
                    System.out.println("ID no válido");
                    continue;
                }
                //Este le pregunte a la ia
                if(!id.matches("WS-\\d{2}")){
                    System.out.println("ID no válido");
                    continue;
                }
                System.out.println("Añade la ciudad");
                String ciudad= sc.nextLine().trim();
                if(ciudad.isEmpty()){
                    System.out.println("Ciudad no válida");
                    continue;
                }
                String anterior= mapa.put(id,ciudad);
                if(anterior==null){
                    System.out.println("Añadida " + id + " en " + ciudad);
                }
                else{
                    System.out.println(id + ": "+anterior+"->"+ciudad);
                }
            }
            else if(opcion==3){
                System.out.println("Añade el id");
                String id = sc.nextLine().trim().toUpperCase();
                if(id.isEmpty()){
                    System.out.println("ID no válido");
                    continue;
                }
                //El put no se de donde se lo aha sacado
                String quitada= mapa.remove(id);
                if(quitada==null){
                    System.out.println("Esa estación no estaba apuntada");
                }
                else{
                    System.out.println("Quitada " + id);
                }
            }
            else if (opcion == 4) {
                System.out.println("Cerrando WM_W...");
                sc.close();
                System.exit(0);
            }
        }

    }

}
