CREATE TABLE IF NOT EXISTS mensajes (
    id        BIGSERIAL PRIMARY KEY,
    recibido  TIMESTAMP NOT NULL DEFAULT NOW(),
    tipo      VARCHAR(40) NOT NULL,
    origen    INTEGER NOT NULL,
    destino   INTEGER NOT NULL,
    lamport   BIGINT NOT NULL,
    datos     TEXT
);

CREATE TABLE IF NOT EXISTS alertas (
    id        BIGSERIAL PRIMARY KEY,
    recibido  TIMESTAMP NOT NULL DEFAULT NOW(),
    detalle   TEXT NOT NULL
);
