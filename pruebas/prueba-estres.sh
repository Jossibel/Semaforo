#!/bin/bash
# Prueba de estrés de la exclusión mutua con red inestable (20 % de pérdida, 100 ms de retardo).
# No necesita Docker, solo JDK 21. Con 25 rondas por algoritmo tarda unos 7 minutos.
# Uso: bash pruebas/prueba-estres.sh [rondas]
cd "$(dirname "$0")/.."
MAIN=nodo-semaforo/src/main/java/ec/edu/unl/semaforos
TEST=nodo-semaforo/src/test/java/ec/edu/unl/semaforos
rm -rf pruebas/out
mkdir -p pruebas/out
javac -encoding UTF-8 -d pruebas/out \
  $MAIN/comunicacion/Mensaje.java $MAIN/comunicacion/TipoMensaje.java \
  $MAIN/comunicacion/Transporte.java $MAIN/comunicacion/RedSimulada.java \
  $MAIN/algoritmos/*/*.java \
  $TEST/RedDePrueba.java $TEST/NodoDePrueba.java $TEST/PruebaEstres.java
java -Dstdout.encoding=UTF-8 -cp pruebas/out ec.edu.unl.semaforos.PruebaEstres "${1:-25}"
