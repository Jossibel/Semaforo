package ec.edu.unl.semaforos.nodo;

/**
 * Ciclo de luces de la intersección. La duración del verde la decide el consenso bizantino
 * y se aplica desde el siguiente verde.
 */
public class CicloSemaforo {

    private Luz luz = Luz.ROJO;
    private int restante = Luz.ROJO.getSegundos();
    private int segundosVerde = Luz.VERDE.getSegundos();

    /** Devuelve true si en este segundo hubo cambio de luz. */
    public synchronized boolean avanzarUnSegundo() {
        restante--;
        if (restante <= 0) {
            luz = luz.siguiente();
            restante = luz == Luz.VERDE ? segundosVerde : luz.getSegundos();
            return true;
        }
        return false;
    }

    public synchronized Luz getLuz() {
        return luz;
    }

    public synchronized int getSegundosVerde() {
        return segundosVerde;
    }

    public synchronized void setSegundosVerde(int segundos) {
        this.segundosVerde = segundos;
    }
}
