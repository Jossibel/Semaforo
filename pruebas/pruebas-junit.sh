#!/bin/bash
# Corre las pruebas JUnit del nodo (nodo-semaforo/src/test) con Maven dentro de Docker,
# así no hace falta tener Maven instalado. Tarda cerca de un minuto, más la primera descarga.
# Uso: bash pruebas/pruebas-junit.sh
cd "$(dirname "$0")/../nodo-semaforo"
docker run --rm -v "$PWD":/app -v semaforos-m2:/root/.m2 -w /app maven:3.9-eclipse-temurin-21 \
  mvn test | grep -E "Running|Tests run|FAIL|ERROR|BUILD"
echo
echo "Detalle por clase en nodo-semaforo/target/surefire-reports/"
