package ec.edu.unl.semaforos;

import ec.edu.unl.semaforos.algoritmos.exclusion.ExclusionMutua;
import ec.edu.unl.semaforos.algoritmos.reloj.RelojLamport;
import ec.edu.unl.semaforos.comunicacion.Mensaje;
import ec.edu.unl.semaforos.comunicacion.TipoMensaje;

import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import java.util.stream.Collectors;

/**
 * Red en memoria para probar los algoritmos sin RabbitMQ ni Docker.
 * Cada mensaje se entrega con un retardo aleatorio de 5 a 45 ms, así los mensajes pueden llegar
 * desordenados como en la red real. Los nodos usan las mismas clases de algoritmos que el microservicio.
 * También hace de servidor de tiempo (id 100) para Cristian.
 */
public class RedDePrueba implements AutoCloseable {

    private final List<Integer> ids;
    private final Map<Integer, NodoDePrueba> nodos = new ConcurrentHashMap<>();
    private final Set<Integer> caidos = ConcurrentHashMap.newKeySet();
    private final ScheduledExecutorService entrega = Executors.newScheduledThreadPool(4);
    private final ScheduledExecutorService periodico = Executors.newScheduledThreadPool(2);
    private final Random azar = new Random(7);
    private final RelojLamport lamportServidor = new RelojLamport();
    private volatile boolean mostrarLog;

    // contadores del tramo compartido para comprobar la exclusión mutua
    private final AtomicInteger dentro = new AtomicInteger();
    private final AtomicInteger maximoDentro = new AtomicInteger();
    private final AtomicInteger entradas = new AtomicInteger();

    public RedDePrueba(boolean mostrarLog, Integer... ids) {
        this.mostrarLog = mostrarLog;
        this.ids = Arrays.asList(ids);
        for (int id : ids) {
            nodos.put(id, new NodoDePrueba(this, id, this.ids));
        }
        // latidos de Bully cada 400 ms y revisión de pérdida del token cada 500 ms
        periodico.scheduleAtFixedRate(() -> vivos().forEach(n -> n.bully.revisarLatido()),
                100, 400, TimeUnit.MILLISECONDS);
        periodico.scheduleAtFixedRate(() -> vivos().stream()
                        .filter(n -> Objects.equals(n.bully.getCoordinador(), n.id))
                        .forEach(n -> n.tokenRing.revisarPerdida()),
                1000, 500, TimeUnit.MILLISECONDS);
    }

    public NodoDePrueba nodo(int id) {
        return nodos.get(id);
    }

    public List<Integer> ids() {
        return ids;
    }

    public List<NodoDePrueba> vivos() {
        return ids.stream().filter(id -> !caidos.contains(id)).map(nodos::get).toList();
    }

    public boolean estaCaido(int id) {
        return caidos.contains(id);
    }

    public void caer(int id) {
        caidos.add(id);
    }

    public void recuperar(int id) {
        caidos.remove(id);
        nodos.get(id).bully.reiniciar();
    }

    public void configurarRedDeTodos(int perdidaPorcentaje, long retardoMs) {
        nodos.values().forEach(n -> n.red.configurar(perdidaPorcentaje, retardoMs));
    }

    public void setMostrarLog(boolean mostrarLog) {
        this.mostrarLog = mostrarLog;
    }

    public void log(String texto) {
        if (mostrarLog) {
            System.out.println(texto);
        }
    }

    /** Coordinador que ve cada nodo, por ejemplo "n1->4  n2->4  n3->4  n4->4". */
    public String coordinadores() {
        return ids.stream()
                .map(id -> "n" + id + (estaCaido(id) ? "(caído)" : "") + "->" + nodos.get(id).bully.getCoordinador())
                .collect(Collectors.joining("  "));
    }

    public Set<Integer> coordinadoresDeLosVivos() {
        return vivos().stream().map(n -> n.bully.getCoordinador()).collect(Collectors.toSet());
    }

    // ---------- tramo compartido ----------

    public void reiniciarContadoresTramo() {
        dentro.set(0);
        maximoDentro.set(0);
        entradas.set(0);
    }

    /** Todos los nodos vivos piden el tramo al mismo tiempo con el algoritmo indicado. */
    public void todosPidenElTramo(Function<NodoDePrueba, ExclusionMutua> algoritmo, long msDentro) {
        vivos().forEach(n -> n.usarTramo(algoritmo.apply(n), msDentro));
    }

    void entraAlTramo(int id, String algoritmo) {
        int ahora = dentro.incrementAndGet();
        maximoDentro.accumulateAndGet(ahora, Math::max);
        entradas.incrementAndGet();
        log("  >>> nodo " + id + " ENTRA al tramo (" + algoritmo + "), dentro=" + ahora);
    }

    void saleDelTramo(int id) {
        dentro.decrementAndGet();
        log("  <<< nodo " + id + " SALE");
    }

    public int entradas() {
        return entradas.get();
    }

    public int maximoDentro() {
        return maximoDentro.get();
    }

    // ---------- entrega de mensajes ----------

    void entregar(Mensaje m, int destino) {
        if (destino == Mensaje.SERVIDOR_TIEMPO) {
            entrega.schedule(() -> responderHora(m), 10 + azar.nextInt(30), TimeUnit.MILLISECONDS);
            return;
        }
        if (caidos.contains(destino)) {
            return;
        }
        entrega.schedule(() -> {
            if (!caidos.contains(destino)) {
                nodos.get(destino).procesar(m);
            }
        }, 5 + azar.nextInt(40), TimeUnit.MILLISECONDS);
    }

    void difundir(Mensaje m) {
        ids.stream().filter(id -> id != m.origen()).forEach(id -> entregar(m, id));
    }

    private void responderHora(Mensaje solicitud) {
        long marca;
        synchronized (lamportServidor) {
            lamportServidor.alRecibir(solicitud.lamport());
            marca = lamportServidor.alEnviar();
        }
        Mensaje respuesta = new Mensaje(TipoMensaje.RESPUESTA_HORA, Mensaje.SERVIDOR_TIEMPO, solicitud.origen(),
                marca, Map.of("hora", System.currentTimeMillis()));
        entregar(respuesta, solicitud.origen());
    }

    public static void esperar(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    @Override
    public void close() {
        periodico.shutdownNow();
        entrega.shutdownNow();
        nodos.values().forEach(NodoDePrueba::cerrar);
    }
}
