package ec.edu.unl.semaforos.algoritmos.reloj;

/**
 * Reloj lógico de Lamport.
 * Regla 1: antes de cada evento local o envío, el contador sube en 1.
 * Regla 2: al recibir un mensaje con marca t, el contador pasa a max(propio, t) + 1.
 */
public class RelojLamport {

    private long contador = 0;

    public synchronized long eventoLocal() {
        contador++;
        return contador;
    }

    public synchronized long alEnviar() {
        contador++;
        return contador;
    }

    public synchronized long alRecibir(long marcaRecibida) {
        contador = Math.max(contador, marcaRecibida) + 1;
        return contador;
    }

    public synchronized long valor() {
        return contador;
    }
}
