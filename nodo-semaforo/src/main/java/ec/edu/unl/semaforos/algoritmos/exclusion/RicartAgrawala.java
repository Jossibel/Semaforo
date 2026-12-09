package ec.edu.unl.semaforos.algoritmos.exclusion;

import ec.edu.unl.semaforos.algoritmos.reloj.RelojLamport;
import ec.edu.unl.semaforos.comunicacion.Mensaje;
import ec.edu.unl.semaforos.comunicacion.TipoMensaje;
import ec.edu.unl.semaforos.comunicacion.Transporte;

import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.stream.Collectors;

/**
 * Exclusión mutua de Ricart y Agrawala (sin coordinador).
 * 1. El nodo que quiere el tramo envía RA_SOLICITUD con su marca de Lamport a todos.
 * 2. Quien recibe responde RA_RESPUESTA enseguida, salvo que esté dentro o que su propia solicitud
 *    sea más antigua (marca menor, y si empatan, id menor). En ese caso difiere la respuesta y envía
 *    RA_DIFERIDO para avisar que está vivo.
 * 3. Entra cuando tiene la respuesta de todos. Al salir responde a los que difirió.
 *
 * Para aguantar mensajes perdidos:
 * - Cada respuesta y cada aviso llevan la marca de la solicitud que contestan; una respuesta vieja no
 *   sirve para una solicitud nueva.
 * - Cada cierto tiempo se reenvía la solicitud a los que todavía no respondieron. El que la recibe
 *   repetida contesta lo mismo que la primera vez.
 * - Si un nodo pasa INTENTOS_SIN_SENAL revisiones sin enviar nada, se considera caído.
 */
public class RicartAgrawala implements ExclusionMutua {

    private static final int INTENTOS_SIN_SENAL = 6;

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
    // nodo -> cuántas revisiones seguidas lleva sin responder nada
    private final Map<Integer, Integer> esperados = new HashMap<>();
    // nodo -> marca de la solicitud que le debo responder, en el orden en que pidieron
    private final Map<Integer, Long> diferidos = new LinkedHashMap<>();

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
        for (int n : nodos) {
            if (n != miId) {
                esperados.put(n, 0);
            }
        }
        registro.accept("Ricart-Agrawala: pido el tramo con marca " + miMarca + ", espero respuesta de "
                + esperados.keySet());
        transporte.difundir(TipoMensaje.RA_SOLICITUD, Map.of("marca", miMarca));
        programarRevision(miMarca);
        revisarSiPuedoEntrar();
    }

    @Override
    public synchronized void liberar() {
        estado = Estado.LIBRE;
        if (!diferidos.isEmpty()) {
            registro.accept("Ricart-Agrawala: salgo del tramo y respondo a los diferidos " + diferidos.keySet());
        }
        diferidos.forEach((nodo, marca) ->
                transporte.enviar(nodo, TipoMensaje.RA_RESPUESTA, Map.of("marca", marca)));
        diferidos.clear();
    }

    @Override
    public synchronized void recibir(Mensaje m) {
        long marca = m.numero("marca");
        switch (m.tipo()) {
            case RA_SOLICITUD -> atenderSolicitud(m.origen(), marca);
            case RA_DIFERIDO -> {
                if (estado == Estado.BUSCANDO && marca == miMarca && esperados.containsKey(m.origen())) {
                    esperados.put(m.origen(), 0);
                }
            }
            case RA_RESPUESTA -> {
                if (estado == Estado.BUSCANDO && marca == miMarca) {
                    esperados.remove(m.origen());
                    revisarSiPuedoEntrar();
                }
            }
            default -> { }
        }
    }

    private void atenderSolicitud(int origen, long marca) {
        Long yaDiferida = diferidos.get(origen);
        if (yaDiferida != null && yaDiferida == marca) {
            // solicitud repetida que ya tengo diferida: repito el aviso
            transporte.enviar(origen, TipoMensaje.RA_DIFERIDO, Map.of("marca", marca));
            return;
        }
        boolean yoPrimero = estado == Estado.DENTRO
                || (estado == Estado.BUSCANDO && (miMarca < marca || (miMarca == marca && miId < origen)));
        if (yoPrimero) {
            diferidos.put(origen, marca);
            transporte.enviar(origen, TipoMensaje.RA_DIFERIDO, Map.of("marca", marca));
            registro.accept("Ricart-Agrawala: difiero al nodo " + origen + " (su marca " + marca
                    + ", la mía " + miMarca + ", estado " + estado + ")");
        } else {
            transporte.enviar(origen, TipoMensaje.RA_RESPUESTA, Map.of("marca", marca));
        }
    }

    private void programarRevision(long marcaSolicitud) {
        planificador.schedule(() -> revisar(marcaSolicitud), esperaMs, TimeUnit.MILLISECONDS);
    }

    /** Reenvía la solicitud a los que no respondieron y descarta a los que llevan mucho sin dar señal. */
    private synchronized void revisar(long marcaSolicitud) {
        if (estado != Estado.BUSCANDO || miMarca != marcaSolicitud) {
            return;
        }
        Set<Integer> caidos = esperados.entrySet().stream()
                .filter(e -> e.getValue() >= INTENTOS_SIN_SENAL)
                .map(Map.Entry::getKey)
                .collect(Collectors.toSet());
        if (!caidos.isEmpty()) {
            registro.accept("Ricart-Agrawala: los nodos " + caidos + " no contestaron nada en "
                    + INTENTOS_SIN_SENAL + " intentos, los considero caídos");
            caidos.forEach(esperados::remove);
        }
        esperados.replaceAll((nodo, sinSenal) -> sinSenal + 1);
        if (!esperados.isEmpty()) {
            registro.accept("Ricart-Agrawala: reenvío la solicitud " + miMarca + " a " + esperados.keySet());
            esperados.keySet().forEach(n ->
                    transporte.enviar(n, TipoMensaje.RA_SOLICITUD, Map.of("marca", miMarca)));
            programarRevision(marcaSolicitud);
        }
        revisarSiPuedoEntrar();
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
