package ec.edu.unl.semaforos.algoritmos.reloj;

import ec.edu.unl.semaforos.comunicacion.Mensaje;
import ec.edu.unl.semaforos.comunicacion.TipoMensaje;
import ec.edu.unl.semaforos.comunicacion.Transporte;

import java.util.Map;
import java.util.function.Consumer;

/**
 * Algoritmo de Cristian (cliente).
 * 1. Guarda t0 con su reloj y pide la hora al servidor de tiempo.
 * 2. Al llegar la respuesta con la hora del servidor (Ts) guarda t1.
 * 3. La hora correcta es Ts + (t1 - t0) / 2, porque se asume que la ida y la vuelta tardan lo mismo.
 * 4. Ajusta su reloj con la diferencia entre esa hora y t1.
 */
public class AlgoritmoCristian {

    private final Transporte transporte;
    private final RelojFisico reloj;
    private final Consumer<String> registro;

    private long t0;
    private boolean esperando = false;

    public AlgoritmoCristian(Transporte transporte, RelojFisico reloj, Consumer<String> registro) {
        this.transporte = transporte;
        this.reloj = reloj;
        this.registro = registro;
    }

    public synchronized void sincronizar() {
        t0 = reloj.ahora();
        esperando = true;
        registro.accept("Cristian: pido la hora al servidor de tiempo (t0=" + t0 + ")");
        transporte.enviar(Mensaje.SERVIDOR_TIEMPO, TipoMensaje.SOLICITUD_HORA, Map.of());
    }

    public synchronized void recibir(Mensaje m) {
        if (m.tipo() != TipoMensaje.RESPUESTA_HORA || !esperando) {
            return;
        }
        esperando = false;
        long t1 = reloj.ahora();
        long horaServidor = m.numero("hora");
        long rtt = t1 - t0;
        long horaCorrecta = horaServidor + rtt / 2;
        long ajuste = horaCorrecta - t1;
        reloj.ajustar(ajuste);
        registro.accept("Cristian: Ts=" + horaServidor + " RTT=" + rtt + " ms, ajuste=" + ajuste
                + " ms, diferencia con la hora real ahora=" + reloj.diferenciaConReal() + " ms");
    }
}
