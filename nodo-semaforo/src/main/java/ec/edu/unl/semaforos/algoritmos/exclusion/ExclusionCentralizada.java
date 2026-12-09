package ec.edu.unl.semaforos.algoritmos.exclusion;

import ec.edu.unl.semaforos.comunicacion.Mensaje;
import ec.edu.unl.semaforos.comunicacion.TipoMensaje;
import ec.edu.unl.semaforos.comunicacion.Transporte;

import java.util.ArrayDeque;
import java.util.Deque;
import java.util.Map;
import java.util.concurrent.Executor;
import java.util.function.Consumer;
import java.util.function.Supplier;

/**
 * Exclusión mutua con servidor centralizado. El servidor es el coordinador de la zona.
 * Un nodo envía CENT_SOLICITUD; si el tramo está libre el coordinador responde CENT_CONCEDIDO,
 * si no, lo pone en una cola FIFO. Al salir, el nodo envía CENT_LIBERAR y el coordinador
 * le da el permiso al primero de la cola.
 */
public class ExclusionCentralizada implements ExclusionMutua {

    private final int miId;
    private final Transporte transporte;
    private final Supplier<Integer> coordinador;
    private final Executor ejecutor;
    private final Consumer<String> registro;

    // lado cliente
    private Runnable alEntrar;

    // lado coordinador
    private Integer ocupadoPor = null;
    private final Deque<Integer> cola = new ArrayDeque<>();

    public ExclusionCentralizada(int miId, Transporte transporte, Supplier<Integer> coordinador,
                                 Executor ejecutor, Consumer<String> registro) {
        this.miId = miId;
        this.transporte = transporte;
        this.coordinador = coordinador;
        this.ejecutor = ejecutor;
        this.registro = registro;
    }

    @Override
    public String nombre() {
        return "centralizado";
    }

    @Override
    public synchronized void solicitar(Runnable alEntrar) {
        Integer c = coordinador.get();
        if (c == null) {
            registro.accept("Centralizado: no hay coordinador, no se puede pedir el tramo");
            return;
        }
        this.alEntrar = alEntrar;
        registro.accept("Centralizado: pido el tramo al coordinador " + c);
        if (c == miId) {
            atenderSolicitud(miId);
        } else {
            transporte.enviar(c, TipoMensaje.CENT_SOLICITUD, Map.of());
        }
    }

    @Override
    public synchronized void liberar() {
        Integer c = coordinador.get();
        if (c == null) {
            return;
        }
        if (c == miId) {
            atenderLiberacion(miId);
        } else {
            transporte.enviar(c, TipoMensaje.CENT_LIBERAR, Map.of());
        }
    }

    @Override
    public synchronized void recibir(Mensaje m) {
        switch (m.tipo()) {
            case CENT_SOLICITUD -> atenderSolicitud(m.origen());
            case CENT_LIBERAR -> atenderLiberacion(m.origen());
            case CENT_CONCEDIDO -> entrar();
            default -> { }
        }
    }

    private void atenderSolicitud(int solicitante) {
        if (ocupadoPor == null) {
            ocupadoPor = solicitante;
            conceder(solicitante);
        } else {
            cola.addLast(solicitante);
            registro.accept("Centralizado (coordinador): tramo ocupado por " + ocupadoPor
                    + ", nodo " + solicitante + " a la cola " + cola);
        }
    }

    private void atenderLiberacion(int quien) {
        if (ocupadoPor != null && ocupadoPor == quien) {
            ocupadoPor = cola.pollFirst();
            if (ocupadoPor != null) {
                conceder(ocupadoPor);
            }
        }
    }

    private void conceder(int nodo) {
        registro.accept("Centralizado (coordinador): concedo el tramo al nodo " + nodo);
        if (nodo == miId) {
            entrar();
        } else {
            transporte.enviar(nodo, TipoMensaje.CENT_CONCEDIDO, Map.of());
        }
    }

    private void entrar() {
        Runnable r = alEntrar;
        alEntrar = null;
        if (r != null) {
            ejecutor.execute(r);
        }
    }
}
