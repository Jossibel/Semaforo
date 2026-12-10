#!/bin/bash
# Prueba de fallos con el sistema levantado (docker compose up -d):
#   bash pruebas/prueba-fallos.sh
# 1. Cae el coordinador (nodo4) y se elige otro con Bully.
# 2. Vuelve el nodo4 y recupera la coordinación.
# 3. Elección por Anillo con el nodo4 caído.
# 4. Consenso bizantino con un teniente traidor y después con el comandante traidor.
# 5. Red inestable: los nodos 2 y 3 pierden el 30 % de sus mensajes y tienen 400 ms de retardo,
#    y los cuatro nodos piden el tramo con los tres algoritmos de exclusión mutua.
# 6. Onda verde: después de sincronizar con Cristian, cada intersección va 5 s detrás de la anterior.
# Tarda unos 4 minutos.

estado() {
  for puerto in 9081 9082 9083 9084; do
    linea=$(curl -s --max-time 2 "http://localhost:$puerto/estado" \
      | grep -oE '"(nodo|caido|traidor|coordinador|luz|segundoDelCiclo|segundosVerde|desfaseMs|tieneToken|enTramo|perdidaRed|retardoRed|mensajesPerdidos)":("[^"]*"|[^,}]*)' \
      | tr '\n' ' ')
    echo "${linea:-\"puerto\": $puerto, no responde}"
  done
}

echo "=== Estado inicial ==="
estado

echo
echo "=== 1. Detengo el contenedor nodo4 (coordinador) ==="
docker stop nodo4
echo "esperando 15 s a que los demás detecten la caída y elijan..."
sleep 15
estado

echo
echo "=== 2. Vuelve el nodo4 ==="
docker start nodo4
echo "esperando 40 s a que arranque Spring Boot y gane la elección..."
sleep 40
estado

echo
echo "=== 3. Elección por Anillo con el nodo4 caído (simulado) ==="
curl -s -X POST http://localhost:9084/simular/caida; echo
sleep 8
curl -s -X POST http://localhost:9081/eleccion/anillo; echo
echo "esperando 15 s (el nodo3 reintenta 6 veces con el nodo4 antes de saltarlo)..."
sleep 15
estado
curl -s -X POST http://localhost:9084/simular/recuperar; echo
sleep 8

echo
echo "=== 4a. Consenso con el nodo2 traidor ==="
curl -s -X POST http://localhost:9082/simular/traidor; echo
curl -s -X POST http://localhost:9084/consenso; echo
sleep 5
estado
curl -s -X POST http://localhost:9082/simular/traidor; echo

echo
echo "=== 4b. Consenso con el comandante (nodo4) traidor ==="
curl -s -X POST http://localhost:9084/simular/traidor; echo
curl -s -X POST http://localhost:9084/consenso; echo
sleep 5
estado
curl -s -X POST http://localhost:9084/simular/traidor; echo

echo
echo "=== 5. Red inestable en los nodos 2 y 3 (30 % de pérdida, 400 ms de retardo) ==="
curl -s -X POST "http://localhost:9082/simular/red?perdida=30&retardo=400"; echo
curl -s -X POST "http://localhost:9083/simular/red?perdida=30&retardo=400"; echo
for algoritmo in centralizado ricart token; do
  echo "--- $algoritmo: los 4 nodos piden el tramo a la vez ---"
  for puerto in 9081 9082 9083 9084; do
    curl -s -X POST "http://localhost:$puerto/tramo/$algoritmo" > /dev/null &
  done
  wait
  echo "esperando 40 s..."
  sleep 40
done
estado
echo "--- Alertas del monitor (debe estar vacío: nunca hubo dos nodos en el tramo) ---"
curl -s http://localhost:9080/api/resumen | grep -oE '"alertas":\[("[^"]*",?)*\]'
curl -s -X POST "http://localhost:9082/simular/red?perdida=0&retardo=0"; echo
curl -s -X POST "http://localhost:9083/simular/red?perdida=0&retardo=0"; echo

echo
echo "=== 6. Onda verde después de sincronizar con Cristian ==="
for puerto in 9081 9082 9083 9084; do
  curl -s -X POST "http://localhost:$puerto/reloj/cristian" > /dev/null
done
sleep 2
estado
echo "Con los relojes sincronizados, segundoDelCiclo de cada nodo va 5 s detrás del anterior."
echo "Revisa en docker compose logs las líneas 'Bizantinos: valores recibidos', 'Anillo:' y 'RED:'."
