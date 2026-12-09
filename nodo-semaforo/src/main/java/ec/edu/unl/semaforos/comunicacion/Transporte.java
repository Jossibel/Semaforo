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
}
