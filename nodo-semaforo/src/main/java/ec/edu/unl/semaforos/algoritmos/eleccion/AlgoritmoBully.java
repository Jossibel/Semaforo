package ec.edu.unl.semaforos.algoritmos.eleccion;

import ec.edu.unl.semaforos.comunicacion.Mensaje;
import ec.edu.unl.semaforos.comunicacion.TipoMensaje;
import ec.edu.unl.semaforos.comunicacion.Transporte;

import java.util.List;
import java.util.Map;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

/**
 * Algoritmo del Grandulón (Bully) para elegir la intersección coordinadora de la zona.
 *
 * 1. Un nodo que nota que el coordinador no responde envía ELECCION a todos los ids mayores.
 * 2. Si ningún mayor contesta OK dentro del tiempo de espera, se declara coordinador
 *    y envía COORDINADOR a todos.
 * 3. Si algún mayor contesta OK, se queda esperando el mensaje COORDINADOR. Si no llega,
 *    vuelve a empezar la elección.
 * 4. Un nodo que recibe ELECCION de un id menor le responde OK y arranca su propia elección.
 *
 * El coordinador envía LATIDO cada cierto tiempo. Si un nodo deja de recibirlo, arranca una elección.
 */
public class AlgoritmoBully {

    private final int miId;
    private final List<Integer> nodos;
    private final Transporte transporte;
    private final ScheduledExecutorService planificador;
    private final Consumer<String> registro;

    private final long esperaOkMs;
    private final long esperaCoordinadorMs;
    private final long limiteLatidoMs;

    private volatile Integer coordinador = null;
    private volatile long ultimoLatido = System.currentTimeMillis();
    private boolean enEleccion = false;
    private boolean recibiOk = false;
    private ScheduledFuture<?> temporizador;
    // si el sistema usa la elección por Anillo, al detectar la caída se llama a este en vez de Bully
    private Runnable eleccionAlterna = null;

    public AlgoritmoBully(int miId, List<Integer> nodos, Transporte transporte,
                          ScheduledExecutorService planificador, Consumer<String> registro,
                          long esperaOkMs, long esperaCoordinadorMs, long limiteLatidoMs) {
        this.miId = miId;
        this.nodos = nodos;
        this.transporte = transporte;
        this.planificador = planificador;
        this.registro = registro;
        this.esperaOkMs = esperaOkMs;
        this.esperaCoordinadorMs = esperaCoordinadorMs;
        this.limiteLatidoMs = limiteLatidoMs;
    }

    public synchronized void iniciarEleccion() {
        if (enEleccion) {
            return;
        }
        enEleccion = true;
        recibiOk = false;
        boolean hayMayores = false;
        for (int id : nodos) {
            if (id > miId) {
                transporte.enviar(id, TipoMensaje.ELECCION, Map.of());
                hayMayores = true;
            }
        }
        if (!hayMayores) {
            registro.accept("Bully: no hay nodos con id mayor que el mío");
            asumirCoordinacion();
            return;
        }
        registro.accept("Bully: inicio elección, envié ELECCION a los nodos con id mayor que " + miId);
        programar(esperaOkMs, this::terminoEsperaOk);
    }

    private synchronized void terminoEsperaOk() {
        if (!enEleccion) {
            return;
        }
        if (!recibiOk) {
            registro.accept("Bully: ningún nodo mayor respondió OK");
            asumirCoordinacion();
        } else {
            registro.accept("Bully: un nodo mayor respondió, espero su mensaje COORDINADOR");
            programar(esperaCoordinadorMs, this::terminoEsperaCoordinador);
        }
    }

    private synchronized void terminoEsperaCoordinador() {
        if (enEleccion) {
            registro.accept("Bully: no llegó COORDINADOR, repito la elección");
            enEleccion = false;
            iniciarEleccion();
        }
    }

    private void asumirCoordinacion() {
        enEleccion = false;
        cancelarTemporizador();
        cambiarCoordinador(miId);
        transporte.difundir(TipoMensaje.COORDINADOR, Map.of("coordinador", miId));
    }

    public synchronized void recibir(Mensaje m) {
        switch (m.tipo()) {
            case ELECCION -> {
                if (m.origen() < miId) {
                    transporte.enviar(m.origen(), TipoMensaje.OK, Map.of());
                    iniciarEleccion();
                }
            }
            case OK -> {
                if (enEleccion) {
                    recibiOk = true;
                }
            }
            case COORDINADOR -> {
                int nuevo = ((Number) m.datos().get("coordinador")).intValue();
                if (nuevo < miId) {
                    // Un nodo menor se declaró coordinador pero yo estoy vivo y tengo id mayor
                    registro.accept("Bully: nodo " + nuevo + " se declaró coordinador, pero mi id es mayor");
                    iniciarEleccion();
                } else {
                    enEleccion = false;
                    cancelarTemporizador();
                    ultimoLatido = System.currentTimeMillis();
                    cambiarCoordinador(nuevo);
                }
            }
            case LATIDO -> {
                if (coordinador != null && m.origen() == coordinador) {
                    ultimoLatido = System.currentTimeMillis();
                } else if (m.origen() > miId && (coordinador == null || m.origen() > coordinador)) {
                    // un nodo de id mayor que el coordinador que conozco envía latidos: es el coordinador
                    // (me perdí su anuncio, por ejemplo porque se perdió en la red)
                    enEleccion = false;
                    cancelarTemporizador();
                    ultimoLatido = System.currentTimeMillis();
                    cambiarCoordinador(m.origen());
                }
            }
            default -> { }
        }
    }

    /** Se llama de forma periódica desde el nodo. */
    public synchronized void revisarLatido() {
        if (coordinador != null && coordinador == miId) {
            transporte.difundir(TipoMensaje.LATIDO, Map.of());
            return;
        }
        if (enEleccion) {
            return;
        }
        long sinLatido = System.currentTimeMillis() - ultimoLatido;
        if (coordinador == null || sinLatido > limiteLatidoMs) {
            registro.accept("Elección: el coordinador " + coordinador + " no responde hace " + sinLatido + " ms");
            if (eleccionAlterna != null) {
                ultimoLatido = System.currentTimeMillis();
                planificador.execute(eleccionAlterna);
            } else {
                iniciarEleccion();
            }
        }
    }

    /** Cuando el nodo vuelve después de una caída simulada. */
    public synchronized void reiniciar() {
        cancelarTemporizador();
        coordinador = null;
        enEleccion = false;
        if (eleccionAlterna != null) {
            ultimoLatido = System.currentTimeMillis();
            planificador.execute(eleccionAlterna);
        } else {
            iniciarEleccion();
        }
    }

    public synchronized void setEleccionAlterna(Runnable eleccionAlterna) {
        this.eleccionAlterna = eleccionAlterna;
    }

    /** Lo usa la elección por Anillo para dejar registrado el ganador. */
    public synchronized void establecerCoordinador(int nuevo) {
        if (nuevo < miId) {
            // anuncio atrasado (por ejemplo de una elección por anillo que terminó mientras yo estaba caído):
            // estoy vivo y tengo id mayor, así que no lo acepto y empiezo una elección
            registro.accept("Elección: me anuncian al nodo " + nuevo + " como coordinador, pero mi id es mayor");
            planificador.execute(eleccionAlterna != null ? eleccionAlterna : this::iniciarEleccion);
            return;
        }
        enEleccion = false;
        cancelarTemporizador();
        ultimoLatido = System.currentTimeMillis();
        cambiarCoordinador(nuevo);
    }

    public Integer getCoordinador() {
        return coordinador;
    }

    private void cambiarCoordinador(int nuevo) {
        if (coordinador == null || coordinador != nuevo) {
            registro.accept("Bully: nuevo coordinador de la zona -> nodo " + nuevo);
        }
        coordinador = nuevo;
    }

    private void programar(long ms, Runnable tarea) {
        cancelarTemporizador();
        temporizador = planificador.schedule(tarea, ms, TimeUnit.MILLISECONDS);
    }

    private void cancelarTemporizador() {
        if (temporizador != null) {
            temporizador.cancel(false);
            temporizador = null;
        }
    }
}
