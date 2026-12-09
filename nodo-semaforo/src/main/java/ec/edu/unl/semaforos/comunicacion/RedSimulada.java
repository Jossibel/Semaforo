package ec.edu.unl.semaforos.comunicacion;

import java.util.Random;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

/**
 * Simula problemas de comunicación en los mensajes que salen de un nodo.
 * - perdida: porcentaje de mensajes que no llegan a enviarse (0 a 100).
 * - retardo: tiempo promedio que tarda cada mensaje. Cada mensaje espera entre la mitad y una vez y media
 *   ese valor, por eso los mensajes también pueden llegar desordenados.
 */
public class RedSimulada {

    private final ScheduledExecutorService planificador;
    private final Consumer<String> registro;
    private final Random azar;
    private volatile int perdidaPorcentaje = 0;
    private volatile long retardoMs = 0;
    private long perdidos = 0;

    public RedSimulada(ScheduledExecutorService planificador, Consumer<String> registro, long semilla) {
        this.planificador = planificador;
        this.registro = registro;
        this.azar = new Random(semilla);
    }

    public void configurar(int perdidaPorcentaje, long retardoMs) {
        this.perdidaPorcentaje = Math.max(0, Math.min(100, perdidaPorcentaje));
        this.retardoMs = Math.max(0, retardoMs);
        registro.accept("RED: pérdida " + this.perdidaPorcentaje + " %, retardo " + this.retardoMs + " ms");
    }

    public void enviar(String descripcion, Runnable envio) {
        boolean seCae;
        long espera;
        synchronized (this) {
            seCae = perdidaPorcentaje > 0 && azar.nextInt(100) < perdidaPorcentaje;
            espera = retardoMs > 0 ? retardoMs / 2 + (long) (azar.nextDouble() * retardoMs) : 0;
            if (seCae) {
                perdidos++;
            }
        }
        if (seCae) {
            registro.accept("RED: se perdió " + descripcion);
            return;
        }
        if (espera == 0) {
            envio.run();
        } else {
            planificador.schedule(envio, espera, TimeUnit.MILLISECONDS);
        }
    }

    public int getPerdidaPorcentaje() {
        return perdidaPorcentaje;
    }

    public long getRetardoMs() {
        return retardoMs;
    }

    public synchronized long getPerdidos() {
        return perdidos;
    }
}
