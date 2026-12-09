package ec.edu.unl.semaforos.comunicacion;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * Mensaje que viaja entre nodos por RabbitMQ.
 * destino = 0 significa que va a todos los nodos.
 * lamport es la marca del reloj lógico del emisor al momento de enviar.
 */
public record Mensaje(
        TipoMensaje tipo,
        int origen,
        int destino,
        long lamport,
        Map<String, Object> datos) {

    public static final int TODOS = 0;
    public static final int SERVIDOR_TIEMPO = 100;

    public long numero(String clave) {
        return ((Number) datos.get(clave)).longValue();
    }

    public int entero(String clave) {
        return ((Number) datos.get(clave)).intValue();
    }

    public List<Integer> listaEnteros(String clave) {
        List<Integer> lista = new ArrayList<>();
        for (Object o : (List<?>) datos.get(clave)) {
            lista.add(((Number) o).intValue());
        }
        return lista;
    }
}
