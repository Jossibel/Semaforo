package ec.edu.unl.tiempo;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.stereotype.Component;

import java.util.LinkedHashMap;
import java.util.Map;

import static ec.edu.unl.tiempo.ServidorTiempoApplication.EXCHANGE;
import static ec.edu.unl.tiempo.ServidorTiempoApplication.MI_ID;

/**
 * Responde RESPUESTA_HORA con la hora del computador, que se toma como hora de referencia.
 * También lleva su propio reloj de Lamport para que sus mensajes tengan marca.
 */
@Component
public class ReceptorHora {

    private static final Logger log = LoggerFactory.getLogger(ReceptorHora.class);

    private final ObjectMapper mapper = new ObjectMapper();
    private final RabbitTemplate rabbit;
    private long lamport = 0;

    public ReceptorHora(RabbitTemplate rabbit) {
        this.rabbit = rabbit;
    }

    @RabbitListener(queues = "cola.tiempo")
    public void recibir(Message mensaje) throws Exception {
        Map<?, ?> m = mapper.readValue(mensaje.getBody(), Map.class);
        if (!"SOLICITUD_HORA".equals(m.get("tipo"))) {
            return;
        }
        int origen = ((Number) m.get("origen")).intValue();
        long marcaRecibida = ((Number) m.get("lamport")).longValue();
        long hora;
        long marca;
        synchronized (this) {
            lamport = Math.max(lamport, marcaRecibida) + 1;
            lamport++;
            marca = lamport;
            hora = System.currentTimeMillis();
        }
        Map<String, Object> respuesta = new LinkedHashMap<>();
        respuesta.put("tipo", "RESPUESTA_HORA");
        respuesta.put("origen", MI_ID);
        respuesta.put("destino", origen);
        respuesta.put("lamport", marca);
        respuesta.put("datos", Map.of("hora", hora));
        log.info("[L={}] Cristian: el nodo {} pide la hora, respondo {}", marca, origen, hora);
        MessageProperties propiedades = new MessageProperties();
        propiedades.setContentType(MessageProperties.CONTENT_TYPE_JSON);
        propiedades.setContentEncoding("UTF-8");
        rabbit.send(EXCHANGE, "nodo." + origen, new Message(mapper.writeValueAsBytes(respuesta), propiedades));
    }
}
