package ec.edu.unl.semaforos.algoritmos.reloj;

import ec.edu.unl.semaforos.comunicacion.Mensaje;
import ec.edu.unl.semaforos.comunicacion.TipoMensaje;
import ec.edu.unl.semaforos.comunicacion.Transporte;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

/**
 * Algoritmo de Berkeley. Lo ejecuta el coordinador de la zona (elegido con Bully o Anillo).
 * 1. El coordinador envía BERKELEY_SOLICITUD a todos.
 * 2. Cada nodo responde con la hora de su reloj.
 * 3. El coordinador estima la diferencia de cada nodo (sumando la mitad del RTT),
 *    descarta las que pasan del límite y saca el promedio, contándose a sí mismo con diferencia 0.
 * 4. A cada nodo le envía cuánto debe ajustar: promedio - diferencia del nodo.
 */
public class AlgoritmoBerkeley {

    private final int miId;
    private final Transporte transporte;
    private final RelojFisico reloj;
    private final ScheduledExecutorService planificador;
    private final Consumer<String> registro;
    private final long esperaRespuestasMs;
    private final long limiteDiferenciaMs;

    private boolean enRonda = false;
    private long horaEnvio;
    private final Map<Integer, Long> diferencias = new HashMap<>();

    public AlgoritmoBerkeley(int miId, Transporte transporte, RelojFisico reloj,
                             ScheduledExecutorService planificador, Consumer<String> registro,
                             long esperaRespuestasMs, long limiteDiferenciaMs) {
        this.miId = miId;
        this.transporte = transporte;
        this.reloj = reloj;
        this.planificador = planificador;
        this.registro = registro;
        this.esperaRespuestasMs = esperaRespuestasMs;
        this.limiteDiferenciaMs = limiteDiferenciaMs;
    }

    /** Solo debe llamarlo el coordinador. */
    public synchronized void iniciarRonda() {
        if (enRonda) {
            return;
        }
        enRonda = true;
        diferencias.clear();
        diferencias.put(miId, 0L);
        horaEnvio = reloj.ahora();
        registro.accept("Berkeley: soy el coordinador, pido la hora a todos los nodos");
        transporte.difundir(TipoMensaje.BERKELEY_SOLICITUD, Map.of("hora", horaEnvio));
        planificador.schedule(this::calcularAjustes, esperaRespuestasMs, TimeUnit.MILLISECONDS);
    }

    public synchronized void recibir(Mensaje m) {
        switch (m.tipo()) {
            case BERKELEY_SOLICITUD ->
                    transporte.enviar(m.origen(), TipoMensaje.BERKELEY_RESPUESTA, Map.of("hora", reloj.ahora()));
            case BERKELEY_RESPUESTA -> {
                if (!enRonda) {
                    return;
                }
                long ahora = reloj.ahora();
                long rtt = ahora - horaEnvio;
                long diferencia = m.numero("hora") + rtt / 2 - ahora;
                diferencias.put(m.origen(), diferencia);
                registro.accept("Berkeley: nodo " + m.origen() + " está a " + diferencia + " ms de mi reloj");
            }
            case BERKELEY_AJUSTE -> {
                long ajuste = m.numero("ajuste");
                reloj.ajustar(ajuste);
                registro.accept("Berkeley: el coordinador me indica ajustar " + ajuste
                        + " ms, diferencia con la hora real ahora=" + reloj.diferenciaConReal() + " ms");
            }
            default -> { }
        }
    }

    private synchronized void calcularAjustes() {
        enRonda = false;
        long suma = 0;
        int cuenta = 0;
        for (Map.Entry<Integer, Long> e : diferencias.entrySet()) {
            if (Math.abs(e.getValue()) > limiteDiferenciaMs) {
                registro.accept("Berkeley: descarto el nodo " + e.getKey() + " para el promedio (diferencia "
                        + e.getValue() + " ms)");
                continue;
            }
            suma += e.getValue();
            cuenta++;
        }
        long promedio = suma / cuenta;
        registro.accept("Berkeley: diferencias=" + diferencias + " promedio=" + promedio + " ms");
        for (Map.Entry<Integer, Long> e : diferencias.entrySet()) {
            long ajuste = promedio - e.getValue();
            if (e.getKey() == miId) {
                reloj.ajustar(ajuste);
                registro.accept("Berkeley: me ajusto " + ajuste + " ms");
            } else {
                transporte.enviar(e.getKey(), TipoMensaje.BERKELEY_AJUSTE, Map.of("ajuste", ajuste));
            }
        }
    }
}
