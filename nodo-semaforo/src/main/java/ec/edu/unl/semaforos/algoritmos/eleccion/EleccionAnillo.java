package ec.edu.unl.semaforos.algoritmos.eleccion;

import ec.edu.unl.semaforos.algoritmos.anillo.AnilloLogico;
import ec.edu.unl.semaforos.comunicacion.Mensaje;
import ec.edu.unl.semaforos.comunicacion.TipoMensaje;

import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;
import java.util.function.IntConsumer;

/**
 * Algoritmo de elección en Anillo.
 * 1. El nodo que detecta la caída envía ANILLO_ELECCION a su sucesor con una lista que lleva su id.
 * 2. Cada nodo agrega su id a la lista y la pasa a su sucesor (los caídos se saltan con el ACK).
 * 3. Cuando la lista vuelve a un nodo que ya está en ella, la vuelta terminó: gana el id mayor.
 * 4. Ese nodo envía ANILLO_COORDINADOR por el anillo hasta que regresa al que lo inició.
 */
public class EleccionAnillo {

    private final int miId;
    private final AnilloLogico anillo;
    private final IntConsumer alElegir;
    private final Consumer<String> registro;

    public EleccionAnillo(int miId, AnilloLogico anillo, IntConsumer alElegir, Consumer<String> registro) {
        this.miId = miId;
        this.anillo = anillo;
        this.alElegir = alElegir;
        this.registro = registro;
    }

    public synchronized void iniciar() {
        registro.accept("Anillo: inicio elección, envío la lista [" + miId + "] al sucesor");
        List<Integer> lista = List.of(miId);
        anillo.enviarAlSiguiente(TipoMensaje.ANILLO_ELECCION, Map.of("lista", lista), () -> anunciar(miId));
    }

    public synchronized void recibir(Mensaje m) {
        switch (m.tipo()) {
            case ANILLO_ELECCION -> {
                List<Integer> lista = m.listaEnteros("lista");
                if (lista.contains(miId)) {
                    int ganador = Collections.max(lista);
                    registro.accept("Anillo: la lista dio la vuelta " + lista + ", gana el nodo " + ganador);
                    anunciar(ganador);
                } else {
                    List<Integer> nueva = agregarMiId(lista);
                    registro.accept("Anillo: agrego mi id y paso la lista " + nueva);
                    anillo.enviarAlSiguiente(TipoMensaje.ANILLO_ELECCION, Map.of("lista", nueva),
                            () -> anunciar(Collections.max(nueva)));
                }
            }
            case ANILLO_COORDINADOR -> {
                int coordinador = m.entero("coordinador");
                int iniciador = m.entero("iniciador");
                alElegir.accept(coordinador);
                if (iniciador != miId) {
                    anillo.enviarAlSiguiente(TipoMensaje.ANILLO_COORDINADOR,
                            Map.of("coordinador", coordinador, "iniciador", iniciador), () -> { });
                }
            }
            default -> { }
        }
    }

    /** Arma una lista nueva con los ids que llegaron y mi id al final. */
    private List<Integer> agregarMiId(List<Integer> lista) {
        Integer[] ids = new Integer[lista.size() + 1];
        for (int i = 0; i < lista.size(); i++) {
            ids[i] = lista.get(i);
        }
        ids[lista.size()] = miId;
        return List.of(ids);
    }

    private void anunciar(int ganador) {
        alElegir.accept(ganador);
        anillo.enviarAlSiguiente(TipoMensaje.ANILLO_COORDINADOR,
                Map.of("coordinador", ganador, "iniciador", miId), () -> { });
    }
}
