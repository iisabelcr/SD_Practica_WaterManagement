package UA_SD.MODELAJEDATOS;

public class Clave {

    public Clave(String id, String clave) {
        wsid=id;
        this.clave=clave;
    }

    public String getws_id() {
        return wsid;
    }

    public void setws_id(String wsid) {
        this.wsid = wsid;
    }

    public String getClave() {
        return clave;
    }

    public void setClave(String clave) {
        this.clave = clave;
    }

    public String getFecha() {
        return fecha;
    }

    public void setFecha(String fecha) {
        this.fecha = fecha;
    }

    private String wsid;
    private String clave;
    private String fecha;

    public Clave(String id,String cla,String fecha){
        wsid=id;
        cla=clave;
        this.fecha=fecha;
    }
    public Clave(String clave) {
        this.clave=clave;
    }

}
