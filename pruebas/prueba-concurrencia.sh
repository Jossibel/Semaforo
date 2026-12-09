#!/bin/bash
# Prueba de concurrencia: los 4 nodos piden el tramo compartido al mismo tiempo con cada algoritmo
# de exclusión mutua. Con el sistema levantado (docker compose up), ejecutar:
#   bash pruebas/prueba-concurrencia.sh
# y revisar en el panel (http://localhost:9080) o en los logs que nunca haya dos nodos en el tramo.

for algoritmo in centralizado ricart token; do
  echo "=== $algoritmo: los 4 nodos piden el tramo a la vez ==="
  for puerto in 9081 9082 9083 9084; do
    curl -s -X POST "http://localhost:$puerto/tramo/$algoritmo" &
  done
  wait
  echo
  echo "esperando a que los 4 terminen (3 s cada uno)..."
  sleep 16
done

echo "=== Alertas registradas por el monitor (debe estar vacío) ==="
curl -s http://localhost:9080/api/resumen
echo
