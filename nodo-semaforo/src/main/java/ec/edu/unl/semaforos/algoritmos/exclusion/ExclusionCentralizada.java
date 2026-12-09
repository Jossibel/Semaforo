package ec.edu.unl.semaforos.algoritmos.exclusion;

import ec.edu.unl.semaforos.comunicacion.Mensaje;
import ec.edu.unl.semaforos.comunicacion.TipoMensaje;
import ec.edu.unl.semaforos.comunicacion.Transporte;

import java.util.ArrayDeque;
import java.util.Deque;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.function.Supplier;

/**
 * Exclusión mutua con servidor centralizado. El servidor es el coordinador de la zona.
 * 1. El nodo envía CENT_SOLICITUD al coordinador.
 * 2. Si el tramo está libre, el coordinador responde CENT_CONCEDIDO; si no, pone al nodo en una cola FIFO.
 * 3. Al salir, el nodo envía CENT_LIBERAR y el coordinador le da el permiso al primero de la cola.
 *
 * Cada vez que un nodo quiere entrar, su solicitud lleva un número de pedido nuevo (1, 2, 3...).
 * CENT_CONCEDIDO y CENT_LIBERAR llevan ese mismo número, así se sabe a qué pedido pertenecen.
 *
 * Fallos:
 * - Solicitud o permiso perdido: mientras espera, el nodo reenvía la solicitud cada reenvioMs al
 *   coordinador que conozca en ese momento (si el coordinador cambió, le llega al nuevo).
 * - Permiso repetido: si llega un CENT_CONCEDIDO del pedido que el nodo ya está usando, lo ignora.
 *   Si llega uno de un pedido viejo, lo devuelve con CENT_LIBERAR.
 * - CENT_LIBERAR perdido o nodo caído dentro del tramo: el permiso vence a los vencimientoMs.
 *   Y si el nodo que tiene el permiso vuelve a pedir con un pedido nuevo, es que ya salió.
 */
public class ExclusionCentralizada implements ExclusionMutua {

    private final int miId;
    private final Transporte transporte;
    private final Supplier<Integer> coordinador;
    private final ScheduledExecutorService planificador;
    private final Consumer<String> registro;
    private final long reenvioMs;
    private final long vencimientoMs;

    // ---- lado del nodo que pide el tramo ----
    private long miPedido = 0;
    private boolean esperando = false;
    private boolean dentro = false;
    private Runnable alEntrar;

    // ---- lado del coordinador ----
    private Integer ocupadoPor = null;
    private long pedidoOcupado = 0;
    private final Deque<Integer> cola = new ArrayDeque<>();
    // nodo -> número de su último pedido
    private final Map<Integer, Long> pedidos = new HashMap<>();

    public ExclusionCentralizada(int miId, Transporte transporte, Supplier<Integer> coordinador,
                                 ScheduledExecutorService planificador, Consumer<String> registro,
                                 long reenvioMs, long vencimientoMs) {
        this.miId = miId;
        this.transporte = transporte;
        this.coordinador = coordinador;
        this.planificador = planificador;
        this.registro = registro;
        this.reenvioMs = reenvioMs;
        this.vencimientoMs = vencimientoMs;
    }

    @Override
    public String nombre() {
        return "centralizado";
    }

    // ==================== lado del nodo que pide el tramo ====================

    @Override
    public synchronized void solicitar(Runnable alEntrar) {
        if (esperando || dentro) {
            return;
        }
        this.alEntrar = alEntrar;
        esperando = true;
        miPedido++;
        enviarSolicitud(false);
    }

    private synchronized void enviarSolicitud(boolean esReenvio) {
        if (!esperando) {
            return;
        }
        Integer c = coordinador.get();
        if (c == null) {
            registro.accept("Centralizado: no hay coordinador todavía, vuelvo a intentar");
        } else {
            registro.accept("Centralizado: " + (esReenvio ? "reenvío" : "envío") + " el pedido " + miPedido
                    + " al coordinador " + c);
            if (c == miId) {
                atenderSolicitud(miId, miPedido);
            } else {
                transporte.enviar(c, TipoMensaje.CENT_SOLICITUD, Map.of("pedido", miPedido));
            }
        }
        planificador.schedule(() -> enviarSolicitud(true), reenvioMs, TimeUnit.MILLISECONDS);
    }

    @Override
    public synchronized void liberar() {
        dentro = false;
        Integer c = coordinador.get();
        if (c == null) {
            return;
        }
        if (c == miId) {
            atenderLiberacion(miId, miPedido);
        } else {
            transporte.enviar(c, TipoMensaje.CENT_LIBERAR, Map.of("pedido", miPedido));
        }
    }

    private void recibirPermiso(int deQuien, long pedido) {
        if (esperando && pedido == miPedido) {
            esperando = false;
            dentro = true;
            Runnable r = alEntrar;
            alEntrar = null;
            if (r != null) {
                planificador.execute(r);
            }
        } else if (dentro && pedido == miPedido) {
            registro.accept("Centralizado: llegó otra vez el permiso del pedido " + pedido + ", lo ignoro");
        } else {
            registro.accept("Centralizado: llegó el permiso de un pedido viejo (" + pedido + "), lo devuelvo");
            if (deQuien == miId) {
                atenderLiberacion(miId, pedido);
            } else {
                transporte.enviar(deQuien, TipoMensaje.CENT_LIBERAR, Map.of("pedido", pedido));
            }
        }
    }

    // ==================== lado del coordinador ====================

    @Override
    public synchronized void recibir(Mensaje m) {
        switch (m.tipo()) {
            case CENT_SOLICITUD -> atenderSolicitud(m.origen(), m.numero("pedido"));
            case CENT_LIBERAR -> atenderLiberacion(m.origen(), m.numero("pedido"));
            case CENT_CONCEDIDO -> recibirPermiso(m.origen(), m.numero("pedido"));
            default -> { }
        }
    }

    private void atenderSolicitud(int nodo, long pedido) {
        pedidos.put(nodo, pedido);
        if (ocupadoPor == null) {
            conceder(nodo);
        } else if (ocupadoPor == nodo && pedido == pedidoOcupado) {
            // solicitud repetida del que ya tiene el permiso: tal vez no le llegó, se lo repito
            enviarPermiso(nodo, pedido);
        } else if (ocupadoPor == nodo) {
            registro.accept("Centralizado (coordinador): el nodo " + nodo + " pide otra vez con un pedido nuevo,"
                    + " ya salió del tramo");
            conceder(nodo);
        } else if (!cola.contains(nodo)) {
            cola.addLast(nodo);
            registro.accept("Centralizado (coordinador): tramo ocupado por " + ocupadoPor
                    + ", nodo " + nodo + " a la cola " + cola);
        }
    }

    private void atenderLiberacion(int nodo, long pedido) {
        // solo vale si es del permiso que está vigente; un CENT_LIBERAR viejo o repetido no hace nada
        if (ocupadoPor != null && ocupadoPor == nodo && pedido == pedidoOcupado) {
            siguienteDeLaCola();
        }
    }

    private void siguienteDeLaCola() {
        ocupadoPor = null;
        Integer siguiente = cola.pollFirst();
        if (siguiente != null) {
            conceder(siguiente);
        }
    }

    private void conceder(int nodo) {
        long pedido = pedidos.getOrDefault(nodo, 0L);
        ocupadoPor = nodo;
        pedidoOcupado = pedido;
        registro.accept("Centralizado (coordinador): concedo el tramo al nodo " + nodo + " (pedido " + pedido + ")");
        enviarPermiso(nodo, pedido);
        planificador.schedule(() -> revisarVencimiento(nodo, pedido), vencimientoMs, TimeUnit.MILLISECONDS);
    }

    private void enviarPermiso(int nodo, long pedido) {
        if (nodo == miId) {
            recibirPermiso(miId, pedido);
        } else {
            transporte.enviar(nodo, TipoMensaje.CENT_CONCEDIDO, Map.of("pedido", pedido));
        }
    }

    private synchronized void revisarVencimiento(int nodo, long pedido) {
        if (ocupadoPor != null && ocupadoPor == nodo && pedidoOcupado == pedido) {
            registro.accept("Centralizado (coordinador): el permiso del nodo " + nodo + " venció sin CENT_LIBERAR,"
                    + " paso al siguiente de la cola " + cola);
            siguienteDeLaCola();
        }
    }
}
