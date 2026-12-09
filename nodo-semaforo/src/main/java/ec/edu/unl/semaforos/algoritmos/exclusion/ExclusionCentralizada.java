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
 * Un nodo envía CENT_SOLICITUD; si el tramo está libre el coordinador responde CENT_CONCEDIDO,
 * si no, lo pone en una cola FIFO. Al salir, el nodo envía CENT_LIBERAR y el coordinador
 * le da el permiso al primero de la cola.
 *
 * Para aguantar fallos:
 * - Mientras el nodo espera, reenvía la solicitud cada reenvioMs al coordinador que conozca en ese
 *   momento. Así, si el coordinador se cae y se elige otro, la solicitud le llega al nuevo.
 * - El coordinador da el permiso por un tiempo máximo (vencimientoMs). Si el nodo no libera
 *   (se cayó o se perdió CENT_LIBERAR), el permiso vence y pasa al siguiente de la cola.
 * - Una solicitud repetida del que ya tiene el permiso se contesta otra vez con CENT_CONCEDIDO.
 * - Cada permiso lleva un número. El nodo recuerda el número del permiso que está usando y libera con él.
 *   Si le llega un CENT_CONCEDIDO repetido de ese mismo permiso mientras está en el tramo, lo ignora
 *   (antes lo devolvía con CENT_LIBERAR y el coordinador dejaba entrar a otro estando él adentro).
 *   El coordinador solo acepta un CENT_LIBERAR que traiga el número del permiso vigente.
 * - Cada solicitud lleva el número de pedido del nodo. Si el que tiene el permiso pide con un pedido nuevo,
 *   es que ya salió (su CENT_LIBERAR se perdió): el coordinador le da un permiso nuevo en vez de repetir el viejo.
 */
public class ExclusionCentralizada implements ExclusionMutua {

    private final int miId;
    private final Transporte transporte;
    private final Supplier<Integer> coordinador;
    private final ScheduledExecutorService planificador;
    private final Consumer<String> registro;
    private final long reenvioMs;
    private final long vencimientoMs;

    // lado cliente
    private Runnable alEntrar;
    private boolean esperando = false;
    private long permisoEnUso = -1;
    private long miPedido = 0;

    // lado coordinador
    private Integer ocupadoPor = null;
    private long numeroConcesion = 0;
    private long pedidoDelPermiso = -1;
    private final Deque<Integer> cola = new ArrayDeque<>();
    private final Map<Integer, Long> ultimoPedido = new HashMap<>();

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

    @Override
    public synchronized void solicitar(Runnable alEntrar) {
        if (esperando) {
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
            registro.accept("Centralizado: " + (esReenvio ? "reenvío" : "pido") + " el tramo al coordinador " + c);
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
        long permiso = permisoEnUso;
        permisoEnUso = -1;
        Integer c = coordinador.get();
        if (c == null) {
            return;
        }
        if (c == miId) {
            atenderLiberacion(miId, permiso);
        } else {
            transporte.enviar(c, TipoMensaje.CENT_LIBERAR, Map.of("permiso", permiso));
        }
    }

    @Override
    public synchronized void recibir(Mensaje m) {
        switch (m.tipo()) {
            case CENT_SOLICITUD -> atenderSolicitud(m.origen(), numero(m, "pedido"));
            case CENT_LIBERAR -> atenderLiberacion(m.origen(), numeroPermiso(m));
            case CENT_CONCEDIDO -> {
                long permiso = numeroPermiso(m);
                if (permiso == permisoEnUso) {
                    // copia repetida del permiso que estoy usando: no hago nada
                    return;
                }
                if (esperando && numero(m, "pedido") == miPedido) {
                    entrar(permiso);
                } else {
                    // permiso viejo que llegó tarde: lo devuelvo para no bloquear el tramo
                    transporte.enviar(m.origen(), TipoMensaje.CENT_LIBERAR, Map.of("permiso", permiso));
                }
            }
            default -> { }
        }
    }

    // ---------- lado coordinador ----------

    private void atenderSolicitud(int solicitante, long pedido) {
        ultimoPedido.put(solicitante, pedido);
        if (ocupadoPor == null) {
            ocupadoPor = solicitante;
            conceder(solicitante);
        } else if (ocupadoPor == solicitante && pedido == pedidoDelPermiso) {
            // el CENT_CONCEDIDO anterior pudo perderse: lo repito con el mismo número
            if (solicitante != miId) {
                transporte.enviar(solicitante, TipoMensaje.CENT_CONCEDIDO,
                        Map.of("permiso", numeroConcesion, "pedido", pedido));
            }
        } else if (ocupadoPor == solicitante) {
            // pide otra vez con un pedido nuevo: ya salió y su CENT_LIBERAR se perdió
            registro.accept("Centralizado (coordinador): el nodo " + solicitante
                    + " pide de nuevo, su permiso anterior queda liberado");
            conceder(solicitante);
        } else if (!cola.contains(solicitante)) {
            cola.addLast(solicitante);
            registro.accept("Centralizado (coordinador): tramo ocupado por " + ocupadoPor
                    + ", nodo " + solicitante + " a la cola " + cola);
        }
    }

    private void atenderLiberacion(int quien, long permiso) {
        if (ocupadoPor != null && ocupadoPor == quien) {
            if (permiso == numeroConcesion) {
                siguienteDeLaCola();
            }
        } else {
            cola.remove(quien);
        }
    }

    private void siguienteDeLaCola() {
        ocupadoPor = cola.pollFirst();
        if (ocupadoPor != null) {
            conceder(ocupadoPor);
        }
    }

    private void conceder(int nodo) {
        long numero = ++numeroConcesion;
        pedidoDelPermiso = ultimoPedido.getOrDefault(nodo, -1L);
        registro.accept("Centralizado (coordinador): concedo el tramo al nodo " + nodo);
        if (nodo == miId) {
            if (esperando) {
                entrar(numero);
            } else {
                siguienteDeLaCola();
                return;
            }
        } else {
            transporte.enviar(nodo, TipoMensaje.CENT_CONCEDIDO, Map.of("permiso", numero, "pedido", pedidoDelPermiso));
        }
        planificador.schedule(() -> revisarVencimiento(nodo, numero), vencimientoMs, TimeUnit.MILLISECONDS);
    }

    private synchronized void revisarVencimiento(int nodo, long numero) {
        if (ocupadoPor != null && ocupadoPor == nodo && numeroConcesion == numero) {
            registro.accept("Centralizado (coordinador): el permiso del nodo " + nodo + " venció sin CENT_LIBERAR,"
                    + " paso al siguiente de la cola " + cola);
            siguienteDeLaCola();
        }
    }

    // ---------- lado cliente ----------

    private void entrar(long permiso) {
        esperando = false;
        permisoEnUso = permiso;
        Runnable r = alEntrar;
        alEntrar = null;
        if (r != null) {
            planificador.execute(r);
        }
    }

    private static long numeroPermiso(Mensaje m) {
        return numero(m, "permiso");
    }

    private static long numero(Mensaje m, String campo) {
        Object n = m.datos() == null ? null : m.datos().get(campo);
        return n instanceof Number valor ? valor.longValue() : -2;
    }
}
