package ec.edu.unl.semaforos.comunicacion;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import ec.edu.unl.semaforos.nodo.Nodo;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.stereotype.Component;

/**
 * Lee el conteo de vehículos que publica el sensor por MQTT. Llega como bytes sin tipo de contenido,
 * por eso se recibe el mensaje crudo y se lee el JSON a mano: {"vehiculos": 23}
 */
@Component
public class ReceptorTrafico {

    private static final Logger log = LoggerFactory.getLogger(ReceptorTrafico.class);
    private final ObjectMapper mapper = new ObjectMapper();
    private final Nodo nodo;

    public ReceptorTrafico(Nodo nodo) {
        this.nodo = nodo;
    }

    @RabbitListener(queues = "#{colaTrafico.name}")
    public void recibir(Message mensaje) {
        try {
            JsonNode json = mapper.readTree(mensaje.getBody());
            nodo.actualizarVehiculos(json.get("vehiculos").asInt());
        } catch (Exception e) {
            log.warn("Dato de sensor no válido: {}", new String(mensaje.getBody()));
        }
    }
}
