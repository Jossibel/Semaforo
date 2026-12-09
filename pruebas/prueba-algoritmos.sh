#!/bin/bash
# Prueba de todos los algoritmos con 4 nodos simulados en memoria (no necesita Docker, solo JDK 21).
# Uso: bash pruebas/prueba-algoritmos.sh
cd "$(dirname "$0")/.."
SRC=nodo-semaforo/src/main/java/ec/edu/unl/semaforos
mkdir -p pruebas/out
javac -encoding UTF-8 -d pruebas/out $SRC/comunicacion/Mensaje.java $SRC/comunicacion/TipoMensaje.java \
  $SRC/comunicacion/Transporte.java $SRC/algoritmos/*/*.java pruebas/PruebaAlgoritmos.java
java -Dstdout.encoding=UTF-8 -cp pruebas/out PruebaAlgoritmos | tee pruebas/resultado-prueba-algoritmos.txt
