package ec.edu.unl.semaforos.algoritmos.exclusion;

import ec.edu.unl.semaforos.comunicacion.Mensaje;

/**
 * Recurso compartido: el tramo de vía que une las intersecciones. Solo una intersección a la vez
 * puede poner en verde el paso hacia ese tramo (sección crítica).
 */
public interface ExclusionMutua {

    String nombre();

    /** Pide entrar a la sección crítica. alEntrar se ejecuta cuando el nodo obtiene el permiso. */
    void solicitar(Runnable alEntrar);

    /** Sale de la sección crítica. */
    void liberar();

    void recibir(Mensaje m);
}
