-- copia de todos los mensajes entre procesos
CREATE TABLE IF NOT EXISTS mensajes (
    id        BIGSERIAL PRIMARY KEY,
    recibido  TIMESTAMP NOT NULL DEFAULT NOW(),
    tipo      VARCHAR(40) NOT NULL,
    origen    INTEGER NOT NULL,
    destino   INTEGER NOT NULL,
    lamport   BIGINT NOT NULL,
    datos     TEXT
);

-- violaciones de exclusión mutua que detecta el monitor
CREATE TABLE IF NOT EXISTS alertas (
    id        BIGSERIAL PRIMARY KEY,
    recibido  TIMESTAMP NOT NULL DEFAULT NOW(),
    detalle   TEXT NOT NULL
);

-- cada vez que la zona cambia de coordinador (Bully o Anillo)
CREATE TABLE IF NOT EXISTS coordinadores (
    id          BIGSERIAL PRIMARY KEY,
    desde       TIMESTAMP NOT NULL DEFAULT NOW(),
    nodo        INTEGER NOT NULL,
    algoritmo   VARCHAR(20) NOT NULL,
    anunciado_por INTEGER NOT NULL
);

-- duración del verde que decidió cada teniente en cada ronda del consenso bizantino
CREATE TABLE IF NOT EXISTS decisiones_verde (
    id        BIGSERIAL PRIMARY KEY,
    decidido  TIMESTAMP NOT NULL DEFAULT NOW(),
    ronda     BIGINT NOT NULL,
    nodo      INTEGER NOT NULL,
    segundos  INTEGER NOT NULL
);

-- entradas y salidas del tramo compartido
CREATE TABLE IF NOT EXISTS accesos_tramo (
    id         BIGSERIAL PRIMARY KEY,
    nodo       INTEGER NOT NULL,
    algoritmo  VARCHAR(20) NOT NULL,
    entrada    TIMESTAMP NOT NULL DEFAULT NOW(),
    salida     TIMESTAMP
);
