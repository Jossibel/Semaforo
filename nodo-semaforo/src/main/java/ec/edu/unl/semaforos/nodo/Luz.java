package ec.edu.unl.semaforos.nodo;

public enum Luz {
    VERDE(10),
    AMARILLO(3),
    ROJO(12);

    private final int segundos;

    Luz(int segundos) {
        this.segundos = segundos;
    }

    public int getSegundos() {
        return segundos;
    }

    public Luz siguiente() {
        return switch (this) {
            case VERDE -> AMARILLO;
            case AMARILLO -> ROJO;
            case ROJO -> VERDE;
        };
    }
}
