package ec.edu.unl.semaforos.algoritmos.anillo;

import ec.edu.unl.semaforos.comunicacion.Mensaje;
import ec.edu.unl.semaforos.comunicacion.TipoMensaje;
import ec.edu.unl.semaforos.comunicacion.Transporte;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

/**
 * Anillo lógico 1 -> 2 -> 3 -> 4 -> 1. Lo usan el Token Ring y la elección por Anillo.
 *
 * Cada mensaje que se pasa al sucesor lleva un número de envío y el sucesor contesta ACK_ANILLO con ese número.
 * - Si el ACK no llega, se reintenta al mismo nodo (el mensaje o el ACK se pudo perder en la red).
 * - Después de INTENTOS_POR_NODO intentos sin ACK, el sucesor se da por caído y se envía al siguiente.
 * - El que recibe guarda el último número que le llegó de cada nodo y descarta los repetidos.
 */
public class AnilloLogico {

    private static final int INTENTOS_POR_NODO = 6;

    private final int miId;
    private final List<Integer> orden;
    private final Transporte transporte;
    private final ScheduledExecutorService planificador;
    private final Consumer<String> registro;
    private final long esperaAckMs;

    // empieza en la hora actual para que, si el contenedor se reinicia, sus números sigan siendo mayores
    private long contadorEnvios = System.currentTimeMillis();
    // envíos que todavía no tienen ACK, guardados como "numero@destino"
    private final Set<String> sinAck = ConcurrentHashMap.newKeySet();
    // nodo que envía -> último número de envío que recibí de él
    private final Map<Integer, Long> ultimoRecibido = new HashMap<>();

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
        int posicion = orden.indexOf(id);
        return orden.get((posicion + 1) % orden.size());
    }

    public int primero() {
        return orden.get(0);
    }

    /** Envía al sucesor vivo. Si da toda la vuelta y nadie confirma, ejecuta siNadieResponde. */
    public void enviarAlSiguiente(TipoMensaje tipo, Map<String, Object> datos, Runnable siNadieResponde) {
        long numero;
        synchronized (this) {
            numero = ++contadorEnvios;
        }
        intentar(tipo, datos, numero, siguiente(miId), 1, siNadieResponde);
    }

    private void intentar(TipoMensaje tipo, Map<String, Object> datos, long numero, int destino, int intento,
                          Runnable siNadieResponde) {
        if (destino == miId) {
            // di toda la vuelta sin que nadie confirme: soy el único vivo
            siNadieResponde.run();
            return;
        }
        String clave = numero + "@" + destino;
        sinAck.add(clave);
        Map<String, Object> conNumero = new HashMap<>(datos);
        conNumero.put("envio", numero);
        transporte.enviar(destino, tipo, conNumero);

        // cada reintento espera un poco más que el anterior: 1, 2 y luego 3 veces esperaAckMs
        long espera = esperaAckMs * Math.min(intento, 3);
        planificador.schedule(() -> {
            if (!sinAck.contains(clave)) {
                return; // llegó el ACK
            }
            if (intento < INTENTOS_POR_NODO) {
                registro.accept("Anillo: el nodo " + destino + " no confirmó " + tipo + ", reintento "
                        + (intento + 1) + " de " + INTENTOS_POR_NODO);
                intentar(tipo, datos, numero, destino, intento + 1, siNadieResponde);
            } else {
                sinAck.remove(clave);
                registro.accept("Anillo: el nodo " + destino + " no confirmó " + tipo + " en " + intento
                        + " intentos, lo salto y envío al nodo " + siguiente(destino));
                intentar(tipo, datos, numero, siguiente(destino), 1, siNadieResponde);
            }
        }, espera, TimeUnit.MILLISECONDS);
    }

    /**
     * Se llama al recibir un mensaje del anillo. Siempre contesta el ACK.
     * Devuelve false si es un repetido que ya se procesó (un reintento cuyo ACK se perdió).
     */
    public synchronized boolean confirmarRecepcion(Mensaje m) {
        if (!m.datos().containsKey("envio")) {
            return true;
        }
        long numero = m.numero("envio");
        transporte.enviar(m.origen(), TipoMensaje.ACK_ANILLO, Map.of("envio", numero));
        long ultimo = ultimoRecibido.getOrDefault(m.origen(), 0L);
        if (numero <= ultimo) {
            return false;
        }
        ultimoRecibido.put(m.origen(), numero);
        return true;
    }

    /** Se llama al recibir ACK_ANILLO. */
    public void recibirAck(Mensaje m) {
        sinAck.remove(m.numero("envio") + "@" + m.origen());
    }
}
