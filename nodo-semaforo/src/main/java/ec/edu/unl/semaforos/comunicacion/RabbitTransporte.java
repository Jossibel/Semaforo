package ec.edu.unl.semaforos.comunicacion;

import ec.edu.unl.semaforos.algoritmos.reloj.RelojLamport;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.Executors;

/**
 * Envía los mensajes por RabbitMQ. Antes de cada envío sube el reloj de Lamport
 * y pone la marca en el mensaje. Los mensajes pasan por RedSimulada, que puede perderlos o retrasarlos.
 */
@Component
public class RabbitTransporte implements Transporte {

    private static final Logger log = LoggerFactory.getLogger(RabbitTransporte.class);

    private final RabbitTemplate rabbit;
    private final RelojLamport reloj;
    private final int miId;
    private final RedSimulada red;
    private volatile boolean silenciado = false;

    public RabbitTransporte(RabbitTemplate rabbit, RelojLamport reloj, @Value("${nodo.id}") int miId) {
        this.rabbit = rabbit;
        this.reloj = reloj;
        this.miId = miId;
        this.red = new RedSimulada(Executors.newSingleThreadScheduledExecutor(),
                texto -> log.warn("[L={}] {}", reloj.valor(), texto), miId);
    }

    @Override
    public void enviar(int destino, TipoMensaje tipo, Map<String, Object> datos) {
        if (silenciado) {
            return;
        }
        long marca = reloj.alEnviar();
        Mensaje m = new Mensaje(tipo, miId, destino, marca, datos);
        if (!tipo.esFrecuente()) {
            log.info("[L={}] ENVIO {} -> nodo {} {}", marca, tipo, destino, datos);
        }
        red.enviar(tipo + " para el nodo " + destino,
                () -> rabbit.convertAndSend(RabbitConfig.EXCHANGE, "nodo." + destino, m));
    }

    @Override
    public void difundir(TipoMensaje tipo, Map<String, Object> datos) {
        if (silenciado) {
            return;
        }
        long marca = reloj.alEnviar();
        Mensaje m = new Mensaje(tipo, miId, Mensaje.TODOS, marca, datos);
        if (!tipo.esFrecuente()) {
            log.info("[L={}] DIFUSION {} -> todos {}", marca, tipo, datos);
        }
        red.enviar(tipo + " para todos",
                () -> rabbit.convertAndSend(RabbitConfig.EXCHANGE, RabbitConfig.CLAVE_TODOS, m));
    }

    @Override
    public void silenciar(boolean silenciado) {
        this.silenciado = silenciado;
    }

    @Override
    public void configurarRed(int perdidaPorcentaje, long retardoMs) {
        red.configurar(perdidaPorcentaje, retardoMs);
    }

    /**
     * El estado va solo al monitor (clave "monitor.estado"; las colas de los nodos no la escuchan).
     * Es un canal de supervisión: no pasa por la red simulada y se sigue publicando aunque el nodo
     * esté caído en la simulación, para que el panel pueda mostrarlo y recuperarlo.
     */
    @Override
    public void avisarMonitor(TipoMensaje tipo, Map<String, Object> datos) {
        if (silenciado) {
            return;
        }
        long marca = reloj.alEnviar();
        log.info("[L={}] AVISO {} -> monitor {}", marca, tipo, datos);
        rabbit.convertAndSend(RabbitConfig.EXCHANGE, "monitor.tramo",
                new Mensaje(tipo, miId, Mensaje.MONITOR, marca, datos));
    }

    @Override
    public void publicarEstado(Map<String, Object> estado) {
        Map<String, Object> conRed = new LinkedHashMap<>(estado);
        conRed.put("mensajesPerdidos", red.getPerdidos());
        rabbit.convertAndSend(RabbitConfig.EXCHANGE, "monitor.estado",
                new Mensaje(TipoMensaje.ESTADO, miId, Mensaje.MONITOR, reloj.valor(), conRed));
    }
}
