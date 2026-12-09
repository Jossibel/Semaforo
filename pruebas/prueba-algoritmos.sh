#!/bin/bash
# Demostración narrada de todos los algoritmos con 4 nodos en memoria (no necesita Docker, solo JDK 21).
# Incluye una parte con red inestable (20 % de mensajes perdidos y 100 ms de retardo).
# Uso: bash pruebas/prueba-algoritmos.sh
# Las pruebas automáticas con JUnit están en nodo-semaforo/src/test y se corren con: bash pruebas/pruebas-junit.sh
cd "$(dirname "$0")/.."
MAIN=nodo-semaforo/src/main/java/ec/edu/unl/semaforos
TEST=nodo-semaforo/src/test/java/ec/edu/unl/semaforos
rm -rf pruebas/out
mkdir -p pruebas/out
javac -encoding UTF-8 -d pruebas/out \
  $MAIN/comunicacion/Mensaje.java $MAIN/comunicacion/TipoMensaje.java \
  $MAIN/comunicacion/Transporte.java $MAIN/comunicacion/RedSimulada.java \
  $MAIN/algoritmos/*/*.java \
  $TEST/RedDePrueba.java $TEST/NodoDePrueba.java $TEST/DemostracionAlgoritmos.java
java -Dstdout.encoding=UTF-8 -cp pruebas/out ec.edu.unl.semaforos.DemostracionAlgoritmos \
  | tee pruebas/resultado-prueba-algoritmos.txt
