package ec.edu.unl.semaforos.algoritmos.consenso;

import ec.edu.unl.semaforos.comunicacion.Mensaje;
import ec.edu.unl.semaforos.comunicacion.TipoMensaje;
import ec.edu.unl.semaforos.comunicacion.Transporte;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.IntConsumer;

/**
 * Problema de los generales bizantinos con el algoritmo OM(1) de Lamport, Shostak y Pease.
 * El comandante es el coordinador de la zona y propone cuántos segundos dura el verde.
 * Ronda 1: el comandante envía BIZ_ORDEN con el valor a cada teniente.
 * Ronda 2: cada teniente reenvía a los demás tenientes el valor que recibió (BIZ_REENVIO).
 * Decisión: cada teniente toma la mayoría de los valores que tiene. Si no hay mayoría usa el valor por defecto.
 * Con 4 nodos se tolera 1 traidor (n >= 3f + 1). Un nodo traidor envía valores distintos a cada uno.
 */
public class GeneralesBizantinos {

    public static final int VALOR_POR_DEFECTO = 20;

    private final int miId;
    private final List<Integer> nodos;
    private final Transporte transporte;
    private final ScheduledExecutorService planificador;
    private final Consumer<String> registro;
    private final BooleanSupplier soyTraidor;
    private final IntConsumer alDecidir;
    private final long esperaMs;
    private final Random azar = new Random();

    // ronda -> (nodo que me lo dijo -> valor)
    private final Map<Long, Map<Integer, Integer>> valores = new HashMap<>();

    public GeneralesBizantinos(int miId, List<Integer> nodos, Transporte transporte,
                               ScheduledExecutorService planificador, Consumer<String> registro,
                               BooleanSupplier soyTraidor, IntConsumer alDecidir, long esperaMs) {
        this.miId = miId;
        this.nodos = nodos;
        this.transporte = transporte;
        this.planificador = planificador;
        this.registro = registro;
        this.soyTraidor = soyTraidor;
        this.alDecidir = alDecidir;
        this.esperaMs = esperaMs;
    }

    /** El coordinador inicia una ronda proponiendo un valor. */
    public synchronized void proponer(int valor) {
        long ronda = System.currentTimeMillis();
        registro.accept("Bizantinos: soy el comandante, propongo verde de " + valor + " s"
                + (soyTraidor.getAsBoolean() ? " (pero soy TRAIDOR)" : ""));
        for (int n : nodos) {
            if (n == miId) {
                continue;
            }
            int enviado = soyTraidor.getAsBoolean() ? valorFalso() : valor;
            transporte.enviar(n, TipoMensaje.BIZ_ORDEN, Map.of("ronda", ronda, "valor", enviado));
        }
        alDecidir.accept(valor);
    }

    public synchronized void recibir(Mensaje m) {
        long ronda = m.numero("ronda");
        int valor = m.entero("valor");
        switch (m.tipo()) {
            case BIZ_ORDEN -> {
                valores.computeIfAbsent(ronda, r -> new HashMap<>()).put(m.origen(), valor);
                for (int n : nodos) {
                    if (n == miId || n == m.origen()) {
                        continue;
                    }
                    int reenviado = soyTraidor.getAsBoolean() ? valorFalso() : valor;
                    transporte.enviar(n, TipoMensaje.BIZ_REENVIO,
                            Map.of("ronda", ronda, "valor", reenviado, "comandante", m.origen()));
                }
                planificador.schedule(() -> decidir(ronda), esperaMs, TimeUnit.MILLISECONDS);
            }
            case BIZ_REENVIO -> valores.computeIfAbsent(ronda, r -> new HashMap<>()).put(m.origen(), valor);
            default -> { }
        }
    }

    private synchronized void decidir(long ronda) {
        Map<Integer, Integer> recibidos = valores.remove(ronda);
        // se borran las rondas de hace más de un minuto (por ejemplo, reenvíos que llegaron sin su orden)
        valores.keySet().removeIf(r -> r < ronda - 60_000);
        if (recibidos == null) {
            return;
        }
        Map<Integer, Integer> conteo = new HashMap<>();
        for (int v : recibidos.values()) {
            conteo.merge(v, 1, Integer::sum);
        }
        int decision = VALOR_POR_DEFECTO;
        for (Map.Entry<Integer, Integer> e : conteo.entrySet()) {
            if (e.getValue() * 2 > recibidos.size()) {
                decision = e.getKey();
            }
        }
        registro.accept("Bizantinos: valores recibidos (nodo=valor) " + recibidos + " -> decido verde de "
                + decision + " s" + (decision == VALOR_POR_DEFECTO && !conteo.containsKey(decision)
                ? " (sin mayoría, valor por defecto)" : ""));
        alDecidir.accept(decision);
        transporte.difundir(TipoMensaje.BIZ_DECISION, Map.of("ronda", ronda, "valor", decision));
    }

    private int valorFalso() {
        return 10 + azar.nextInt(51);
    }
}
