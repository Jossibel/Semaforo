package ec.edu.unl.semaforos.algoritmos.anillo;

import ec.edu.unl.semaforos.comunicacion.Mensaje;
import ec.edu.unl.semaforos.comunicacion.TipoMensaje;
import ec.edu.unl.semaforos.comunicacion.Transporte;

import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

/**
 * Anillo lógico 1 -> 2 -> 3 -> 4 -> 1 que usan el Token Ring y la elección por Anillo.
 * Cada envío al sucesor espera un ACK_ANILLO. Si no llega, se reintenta al mismo nodo hasta
 * INTENTOS_POR_NODO veces (el mensaje o el ACK pudieron perderse en la red) y cada reintento espera
 * más que el anterior; si sigue sin confirmar, el sucesor se da por caído y el mensaje se manda al
 * siguiente del anillo.
 * Cada mensaje lleva un idEnvio que no cambia entre reintentos. El ACK devuelve ese idEnvio, así un
 * ACK que llega tarde todavía sirve, y el que recibe puede descartar los mensajes repetidos.
 */
public class AnilloLogico {

    private static final int INTENTOS_POR_NODO = 6;
    private static final int RECORDAR_ENVIOS = 200;

    private final int miId;
    private final List<Integer> orden;
    private final Transporte transporte;
    private final ScheduledExecutorService planificador;
    private final Consumer<String> registro;
    private final long esperaAckMs;
    private final Set<String> pendientes = ConcurrentHashMap.newKeySet();
    // últimos idEnvio recibidos, para descartar repetidos
    private final Set<String> recibidos = Collections.newSetFromMap(new LinkedHashMap<>() {
        @Override
        protected boolean removeEldestEntry(Map.Entry<String, Boolean> masViejo) {
            return size() > RECORDAR_ENVIOS;
        }
    });

    public AnilloLogico(int miId, List<Integer> nodos, Transporte transporte,
                        ScheduledExecutorService planificador, Consumer<String> registro, long esperaAckMs) {
        this.miId = miId;
        this.orden = nodos.stream().sorted().toList();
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
        intentar(tipo, datos, UUID.randomUUID().toString(), siguiente(miId), 1, siNadieResponde);
    }

    private void intentar(TipoMensaje tipo, Map<String, Object> datos, String idEnvio, int destino, int intento,
                          Runnable siNadieResponde) {
        if (destino == miId) {
            siNadieResponde.run();
            return;
        }
        String clave = idEnvio + "@" + destino;
        Map<String, Object> copia = new HashMap<>(datos);
        copia.put("idEnvio", idEnvio);
        pendientes.add(clave);
        transporte.enviar(destino, tipo, copia);
        planificador.schedule(() -> {
            if (!pendientes.contains(clave)) {
                return;
            }
            if (intento < INTENTOS_POR_NODO) {
                registro.accept("Anillo: el nodo " + destino + " no confirmó " + tipo + ", reintento "
                        + (intento + 1) + " de " + INTENTOS_POR_NODO);
                intentar(tipo, datos, idEnvio, destino, intento + 1, siNadieResponde);
            } else {
                pendientes.remove(clave);
                registro.accept("Anillo: el nodo " + destino + " no confirmó " + tipo + " en " + intento
                        + " intentos, lo salto y envío al nodo " + siguiente(destino));
                intentar(tipo, datos, idEnvio, siguiente(destino), 1, siNadieResponde);
            }
        }, esperaAckMs * Math.min(intento, 3), TimeUnit.MILLISECONDS);
    }

    /**
     * Se llama al recibir TOKEN, ANILLO_ELECCION o ANILLO_COORDINADOR. Siempre responde el ACK
     * y devuelve false si el mensaje es un repetido que ya se procesó.
     */
    public boolean confirmarRecepcion(Mensaje m) {
        Object idEnvio = m.datos().get("idEnvio");
        if (idEnvio == null) {
            return true;
        }
        transporte.enviar(m.origen(), TipoMensaje.ACK_ANILLO, Map.of("idEnvio", idEnvio));
        synchronized (recibidos) {
            return recibidos.add(String.valueOf(idEnvio));
        }
    }

    /** Se llama al recibir ACK_ANILLO. */
    public void recibirAck(Mensaje m) {
        pendientes.remove(m.datos().get("idEnvio") + "@" + m.origen());
    }
}
