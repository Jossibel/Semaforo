package ec.edu.unl.semaforos.comunicacion;

public enum TipoMensaje {
    // Elección: algoritmo del Grandulón (Bully)
    ELECCION,
    OK,
    COORDINADOR,
    LATIDO,

    // Elección: algoritmo de Anillo
    ANILLO_ELECCION,
    ANILLO_COORDINADOR,
    // Confirmación de entrega al sucesor en el anillo (si no llega, se salta al siguiente)
    ACK_ANILLO,

    // Sincronización de relojes físicos
    SOLICITUD_HORA,
    RESPUESTA_HORA,
    BERKELEY_SOLICITUD,
    BERKELEY_RESPUESTA,
    BERKELEY_AJUSTE,

    // Exclusión mutua centralizada
    CENT_SOLICITUD,
    CENT_CONCEDIDO,
    CENT_LIBERAR,

    // Exclusión mutua de Ricart y Agrawala
    RA_SOLICITUD,
    RA_RESPUESTA,
    // aviso de que el nodo recibió la solicitud y la difiere (sirve para saber que está vivo)
    RA_DIFERIDO,

    // Exclusión mutua con anillo de token
    TOKEN,

    // Consenso: generales bizantinos (OM(1))
    BIZ_ORDEN,
    BIZ_REENVIO,
    BIZ_DECISION,

    // Avisos para el monitor
    CAMBIO_LUZ,
    SECCION_CRITICA,
    // Estado del nodo que se publica cada segundo para el panel (solo lo recibe el monitor)
    ESTADO,
    // Orden que envía el monitor desde el panel (simular caída, pedir el tramo, etc.)
    COMANDO;

    /** Mensajes que se envían muy seguido y no se escriben en el log para no llenarlo. */
    public boolean esFrecuente() {
        return this == LATIDO || this == TOKEN || this == ACK_ANILLO || this == CAMBIO_LUZ || this == ESTADO;
    }
}
