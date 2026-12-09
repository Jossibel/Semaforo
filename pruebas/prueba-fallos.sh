#!/bin/bash
# Prueba de fallos con el sistema levantado (docker compose up):
#   bash pruebas/prueba-fallos.sh
# 1. Cae el coordinador (nodo4) y se elige otro con Bully.
# 2. Vuelve el nodo4 y recupera la coordinación.
# 3. Elección por Anillo con el nodo4 caído.
# 4. Consenso bizantino con un teniente traidor y después con el comandante traidor.

estado() {
  for puerto in 9081 9082 9083 9084; do
    curl -s --max-time 2 "http://localhost:$puerto/estado" || echo "{\"puerto\": $puerto, \"estado\": \"no responde\"}"
    echo
  done
}

echo "=== Estado inicial ==="
estado

echo "=== 1. Detengo el contenedor nodo4 (coordinador) ==="
docker stop nodo4
echo "esperando 15 s a que los demás detecten la caída y elijan..."
sleep 15
estado

echo "=== 2. Vuelve el nodo4 ==="
docker start nodo4
echo "esperando 40 s a que arranque Spring Boot y gane la elección..."
sleep 40
estado

echo "=== 3. Elección por Anillo con el nodo4 caído (simulado) ==="
curl -s -X POST http://localhost:9084/simular/caida; echo
sleep 8
curl -s -X POST http://localhost:9081/eleccion/anillo; echo
sleep 6
estado
curl -s -X POST http://localhost:9084/simular/recuperar; echo
sleep 8

echo "=== 4a. Consenso con el nodo2 traidor ==="
curl -s -X POST http://localhost:9082/simular/traidor; echo
curl -s -X POST http://localhost:9084/consenso; echo
sleep 5
estado
curl -s -X POST http://localhost:9082/simular/traidor; echo

echo "=== 4b. Consenso con el comandante (nodo4) traidor ==="
curl -s -X POST http://localhost:9084/simular/traidor; echo
curl -s -X POST http://localhost:9084/consenso; echo
sleep 5
estado
curl -s -X POST http://localhost:9084/simular/traidor; echo
echo "Revisa en docker compose logs las líneas 'Bizantinos: valores recibidos' de cada nodo."
