package ec.edu.unl.semaforos.algoritmos.anillo;

import ec.edu.unl.semaforos.comunicacion.Mensaje;
import ec.edu.unl.semaforos.comunicacion.TipoMensaje;
import ec.edu.unl.semaforos.comunicacion.Transporte;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

/**
 * Anillo lógico 1 -> 2 -> 3 -> 4 -> 1 que usan el Token Ring y la elección por Anillo.
 * Cada envío al sucesor espera un ACK_ANILLO. Si no llega a tiempo, el sucesor se da por caído
 * y el mensaje se manda al siguiente del anillo.
 */
public class AnilloLogico {

    private final int miId;
    private final List<Integer> orden;
    private final Transporte transporte;
    private final ScheduledExecutorService planificador;
    private final Consumer<String> registro;
    private final long esperaAckMs;
    private final Map<String, Boolean> pendientes = new ConcurrentHashMap<>();

    public AnilloLogico(int miId, List<Integer> nodos, Transporte transporte,
                        ScheduledExecutorService planificador, Consumer<String> registro, long esperaAckMs) {
        this.miId = miId;
        this.orden = new ArrayList<>(nodos);
        this.orden.sort(Integer::compareTo);
        this.transporte = transporte;
        this.planificador = planificador;
        this.registro = registro;
        this.esperaAckMs = esperaAckMs;
    }

    public int siguiente(int id) {
        int i = orden.indexOf(id);
        return orden.get((i + 1) % orden.size());
    }

    public int primero() {
        return orden.get(0);
    }

    /**
     * Envía al sucesor vivo más cercano. Si da la vuelta completa sin que nadie confirme,
     * ejecuta siNadieResponde.
     */
    public void enviarAlSiguiente(TipoMensaje tipo, Map<String, Object> datos, Runnable siNadieResponde) {
        intentar(tipo, datos, siguiente(miId), siNadieResponde);
    }

    private void intentar(TipoMensaje tipo, Map<String, Object> datos, int destino, Runnable siNadieResponde) {
        if (destino == miId) {
            siNadieResponde.run();
            return;
        }
        String idMsg = UUID.randomUUID().toString();
        Map<String, Object> copia = new HashMap<>(datos);
        copia.put("idMsg", idMsg);
        pendientes.put(idMsg, true);
        transporte.enviar(destino, tipo, copia);
        planificador.schedule(() -> {
            if (pendientes.remove(idMsg) != null) {
                registro.accept("Anillo: el nodo " + destino + " no confirmó " + tipo + ", lo salto y envío al nodo "
                        + siguiente(destino));
                intentar(tipo, datos, siguiente(destino), siNadieResponde);
            }
        }, esperaAckMs, TimeUnit.MILLISECONDS);
    }

    /** Se llama al recibir TOKEN, ANILLO_ELECCION o ANILLO_COORDINADOR. */
    public void confirmarRecepcion(Mensaje m) {
        Object idMsg = m.datos().get("idMsg");
        if (idMsg != null) {
            transporte.enviar(m.origen(), TipoMensaje.ACK_ANILLO, Map.of("idMsg", idMsg));
        }
    }

    /** Se llama al recibir ACK_ANILLO. */
    public void recibirAck(Mensaje m) {
        pendientes.remove(String.valueOf(m.datos().get("idMsg")));
    }
}
