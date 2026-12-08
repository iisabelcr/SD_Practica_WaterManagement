
const https = require('https');
const express = require("express");
const fs = require('fs');
const bodyParser = require("body-parser");
// Se define el puerto
const port=4000;
// Se crea instancia de express
const appSD = express();
appSD.use(bodyParser.json());
//Endpoint que muestra un mensaje de texto
appSD.get('/', (req,res)=>{
    res.send("Conexion haciendo uso de https mediante certificado autofirmado.")
})
appSD.get('/ws', listar_ws);
appSD.get('/ws/{ws_id}', obtener_ws);
appSD.get('/operarios ',listar_operarios);
appSD.get('/riegos',listar_riegos);
appSD.get('/eventos',listar_eventos);
appSD.get('/ws/{ws_id}/clima',actualizar_clima);

function listar_ws(req,res){

}
// Arrancar el servidor
https
    .createServer(
        //Se indican el certificado público y la clave privada
        {
            key: fs.readFileSync("certServ.pem"),
            cert: fs.readFileSync("certServ.pem"),
        },
        appSD
    )
    .listen(port, () => {
        console.log("https API Server listening: "+port);
    });
