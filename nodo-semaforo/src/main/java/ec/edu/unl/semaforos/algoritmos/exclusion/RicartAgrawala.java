package ec.edu.unl.semaforos.algoritmos.exclusion;

import ec.edu.unl.semaforos.algoritmos.reloj.RelojLamport;
import ec.edu.unl.semaforos.comunicacion.Mensaje;
import ec.edu.unl.semaforos.comunicacion.TipoMensaje;
import ec.edu.unl.semaforos.comunicacion.Transporte;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

/**
 * Exclusión mutua de Ricart y Agrawala (sin coordinador).
 * 1. El nodo que quiere el tramo envía RA_SOLICITUD con su marca de Lamport a todos.
 * 2. Quien recibe responde RA_RESPUESTA enseguida, salvo que esté dentro o que su propia solicitud
 *    sea más antigua (marca menor, y si empatan, id menor). En ese caso difiere la respuesta.
 * 3. Entra cuando tiene la respuesta de todos. Al salir responde a los que difirió.
 * Cuando un nodo difiere su respuesta envía RA_DIFERIDO para avisar que está vivo.
 * Si un nodo no envía nada (ni respuesta ni aviso) en el tiempo de espera, se considera caído
 * y no se le espera más.
 */
public class RicartAgrawala implements ExclusionMutua {

    private enum Estado { LIBRE, BUSCANDO, DENTRO }

    private final int miId;
    private final List<Integer> nodos;
    private final Transporte transporte;
    private final RelojLamport lamport;
    private final ScheduledExecutorService planificador;
    private final Consumer<String> registro;
    private final long esperaMs;

    private Estado estado = Estado.LIBRE;
    private long miMarca;
    private Runnable alEntrar;
    private final Set<Integer> esperados = new HashSet<>();
    private final Set<Integer> vivos = new HashSet<>();
    private final List<Integer> diferidos = new ArrayList<>();

    public RicartAgrawala(int miId, List<Integer> nodos, Transporte transporte, RelojLamport lamport,
                          ScheduledExecutorService planificador, Consumer<String> registro, long esperaMs) {
        this.miId = miId;
        this.nodos = nodos;
        this.transporte = transporte;
        this.lamport = lamport;
        this.planificador = planificador;
        this.registro = registro;
        this.esperaMs = esperaMs;
    }

    @Override
    public String nombre() {
        return "ricart";
    }

    @Override
    public synchronized void solicitar(Runnable alEntrar) {
        if (estado != Estado.LIBRE) {
            return;
        }
        this.alEntrar = alEntrar;
        estado = Estado.BUSCANDO;
        miMarca = lamport.eventoLocal();
        esperados.clear();
        vivos.clear();
        for (int n : nodos) {
            if (n != miId) {
                esperados.add(n);
            }
        }
        registro.accept("Ricart-Agrawala: pido el tramo con marca " + miMarca + ", espero respuesta de " + esperados);
        transporte.difundir(TipoMensaje.RA_SOLICITUD, Map.of("marca", miMarca));
        long marcaDeEstaSolicitud = miMarca;
        planificador.schedule(() -> revisarTiempo(marcaDeEstaSolicitud), esperaMs, TimeUnit.MILLISECONDS);
        revisarSiPuedoEntrar();
    }

    @Override
    public synchronized void liberar() {
        estado = Estado.LIBRE;
        if (!diferidos.isEmpty()) {
            registro.accept("Ricart-Agrawala: salgo del tramo y respondo a los diferidos " + diferidos);
        }
        for (int d : diferidos) {
            transporte.enviar(d, TipoMensaje.RA_RESPUESTA, Map.of());
        }
        diferidos.clear();
    }

    @Override
    public synchronized void recibir(Mensaje m) {
        switch (m.tipo()) {
            case RA_SOLICITUD -> {
                long marca = m.numero("marca");
                boolean yoPrimero = estado == Estado.DENTRO
                        || (estado == Estado.BUSCANDO
                        && (miMarca < marca || (miMarca == marca && miId < m.origen())));
                if (yoPrimero) {
                    diferidos.add(m.origen());
                    transporte.enviar(m.origen(), TipoMensaje.RA_DIFERIDO, Map.of());
                    registro.accept("Ricart-Agrawala: difiero al nodo " + m.origen() + " (su marca " + marca
                            + ", la mía " + miMarca + ", estado " + estado + ")");
                } else {
                    transporte.enviar(m.origen(), TipoMensaje.RA_RESPUESTA, Map.of());
                }
            }
            case RA_DIFERIDO -> vivos.add(m.origen());
            case RA_RESPUESTA -> {
                esperados.remove(m.origen());
                revisarSiPuedoEntrar();
            }
            default -> { }
        }
    }

    private synchronized void revisarTiempo(long marcaSolicitud) {
        if (estado != Estado.BUSCANDO || miMarca != marcaSolicitud) {
            return;
        }
        Set<Integer> caidos = new HashSet<>(esperados);
        caidos.removeAll(vivos);
        if (!caidos.isEmpty()) {
            registro.accept("Ricart-Agrawala: los nodos " + caidos + " no contestaron nada en " + esperaMs
                    + " ms, los considero caídos");
            esperados.removeAll(caidos);
            revisarSiPuedoEntrar();
        }
    }

    private void revisarSiPuedoEntrar() {
        if (estado == Estado.BUSCANDO && esperados.isEmpty()) {
            estado = Estado.DENTRO;
            Runnable r = alEntrar;
            alEntrar = null;
            if (r != null) {
                planificador.execute(r);
            }
        }
    }
}
