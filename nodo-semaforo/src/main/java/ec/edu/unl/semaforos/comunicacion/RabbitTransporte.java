package ec.edu.unl.semaforos.comunicacion;

import ec.edu.unl.semaforos.algoritmos.reloj.RelojLamport;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.util.Map;

/**
 * Envía los mensajes por RabbitMQ. Antes de cada envío sube el reloj de Lamport
 * y pone la marca en el mensaje.
 */
@Component
public class RabbitTransporte implements Transporte {

    private static final Logger log = LoggerFactory.getLogger(RabbitTransporte.class);

    private final RabbitTemplate rabbit;
    private final RelojLamport reloj;
    private final int miId;
    private volatile boolean silenciado = false;

    public RabbitTransporte(RabbitTemplate rabbit, RelojLamport reloj, @Value("${nodo.id}") int miId) {
        this.rabbit = rabbit;
        this.reloj = reloj;
        this.miId = miId;
    }

    @Override
    public void enviar(int destino, TipoMensaje tipo, Map<String, Object> datos) {
        if (silenciado) {
            return;
        }
        long marca = reloj.alEnviar();
        Mensaje m = new Mensaje(tipo, miId, destino, marca, datos);
        if (!ruidoso(tipo)) {
            log.info("[L={}] ENVIO {} -> nodo {} {}", marca, tipo, destino, datos);
        }
        rabbit.convertAndSend(RabbitConfig.EXCHANGE, "nodo." + destino, m);
    }

    @Override
    public void difundir(TipoMensaje tipo, Map<String, Object> datos) {
        if (silenciado) {
            return;
        }
        long marca = reloj.alEnviar();
        Mensaje m = new Mensaje(tipo, miId, Mensaje.TODOS, marca, datos);
        if (!ruidoso(tipo)) {
            log.info("[L={}] DIFUSION {} -> todos {}", marca, tipo, datos);
        }
        rabbit.convertAndSend(RabbitConfig.EXCHANGE, RabbitConfig.CLAVE_TODOS, m);
    }

    @Override
    public void silenciar(boolean silenciado) {
        this.silenciado = silenciado;
    }

    private static boolean ruidoso(TipoMensaje t) {
        return t == TipoMensaje.LATIDO || t == TipoMensaje.TOKEN || t == TipoMensaje.ACK_ANILLO
                || t == TipoMensaje.CAMBIO_LUZ;
    }
}
