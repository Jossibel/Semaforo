package ec.edu.unl.semaforos.algoritmos.reloj;

/**
 * Reloj físico simulado de un controlador de semáforo.
 * Todos los contenedores usan la hora del mismo computador, así que le ponemos a cada nodo
 * un desfase inicial y una deriva (ms que se adelanta o atrasa por cada segundo real).
 * Cristian y Berkeley corrigen este reloj con ajustar().
 */
public class RelojFisico {

    private final long inicioReal = System.currentTimeMillis();
    private final double derivaMsPorSegundo;
    private long correccionMs;

    public RelojFisico(long desfaseInicialMs, double derivaMsPorSegundo) {
        this.correccionMs = desfaseInicialMs;
        this.derivaMsPorSegundo = derivaMsPorSegundo;
    }

    public synchronized long ahora() {
        long real = System.currentTimeMillis();
        long deriva = (long) ((real - inicioReal) / 1000.0 * derivaMsPorSegundo);
        return real + correccionMs + deriva;
    }

    /** Suma (o resta, si es negativo) el ajuste al reloj. */
    public synchronized void ajustar(long ajusteMs) {
        correccionMs += ajusteMs;
    }

    /** Cuánto se diferencia este reloj de la hora real del computador. */
    public long diferenciaConReal() {
        return ahora() - System.currentTimeMillis();
    }
}
