package ec.edu.unl.semaforos.nodo;

/**
 * Ciclo de luces de la intersección calculado con el reloj físico del nodo.
 * Todas las intersecciones usan el mismo ciclo (verde + amarillo + rojo), pero cada una arranca su verde
 * DESFASE_ONDA_MS después que la anterior: así se forma la onda verde a lo largo de la avenida.
 * Por eso la sincronización de relojes importa: si el reloj de un nodo está corrido, su verde
 * se adelanta o se atrasa y la onda se rompe.
 * La duración del verde la decide el consenso bizantino. Mientras el nodo está en el tramo compartido
 * su luz queda forzada en verde.
 */
public class CicloSemaforo {

    public static final long DESFASE_ONDA_MS = 5000;

    private final int posicion;
    private int segundosVerde = Luz.VERDE.getSegundos();
    private long verdeForzadoHasta = 0;

    /** posicion: 0 para la primera intersección de la avenida, 1 para la segunda, etc. */
    public CicloSemaforo(int posicion) {
        this.posicion = posicion;
    }

    public synchronized Luz luzEn(long horaMs) {
        if (horaMs < verdeForzadoHasta) {
            return Luz.VERDE;
        }
        long t = milisegundoDelCiclo(horaMs);
        if (t < segundosVerde * 1000L) {
            return Luz.VERDE;
        }
        if (t < (segundosVerde + Luz.AMARILLO.getSegundos()) * 1000L) {
            return Luz.AMARILLO;
        }
        return Luz.ROJO;
    }

    /** En qué segundo del ciclo está esta intersección (0 = empieza su verde). */
    public synchronized long segundoDelCiclo(long horaMs) {
        return milisegundoDelCiclo(horaMs) / 1000;
    }

    public synchronized boolean verdeForzado(long horaMs) {
        return horaMs < verdeForzadoHasta;
    }

    public synchronized void forzarVerde(long hastaMs) {
        this.verdeForzadoHasta = hastaMs;
    }

    public synchronized void quitarVerdeForzado() {
        this.verdeForzadoHasta = 0;
    }

    public synchronized int getSegundosVerde() {
        return segundosVerde;
    }

    public synchronized void setSegundosVerde(int segundos) {
        this.segundosVerde = segundos;
    }

    private long milisegundoDelCiclo(long horaMs) {
        long ciclo = (segundosVerde + Luz.AMARILLO.getSegundos() + Luz.ROJO.getSegundos()) * 1000L;
        return Math.floorMod(horaMs - posicion * DESFASE_ONDA_MS, ciclo);
    }
}
