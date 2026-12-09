package ec.edu.unl.semaforos.comunicacion;

import java.util.Map;

/**
 * Lo que necesitan los algoritmos para comunicarse.
 * La implementación real usa RabbitMQ; en las pruebas se usa una en memoria.
 */
public interface Transporte {

    void enviar(int destino, TipoMensaje tipo, Map<String, Object> datos);

    void difundir(TipoMensaje tipo, Map<String, Object> datos);

    /** Mientras está silenciado no sale ningún mensaje (simulación de caída). */
    default void silenciar(boolean silenciado) {
    }

    /** Simula una red con problemas: porcentaje de mensajes que se pierden y retardo promedio. */
    default void configurarRed(int perdidaPorcentaje, long retardoMs) {
    }

    /** Publica el estado del nodo para el monitor. No cuenta como evento para Lamport. */
    default void publicarEstado(Map<String, Object> estado) {
    }

    /**
     * Avisa al monitor de algo que debe vigilar (entrada y salida del tramo).
     * No pasa por la red simulada: la pérdida y el retardo afectan a los algoritmos, no a quien observa.
     */
    default void avisarMonitor(TipoMensaje tipo, Map<String, Object> datos) {
        difundir(tipo, datos);
    }
}
