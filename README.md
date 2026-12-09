# Control de semáforos inteligentes

Proyecto integrador de Sistemas Distribuidos (UNL, sexto ciclo). Cuatro intersecciones con un nodo controlador cada una, hechos en Spring Boot y comunicados por RabbitMQ.

Integrantes: Jossibel Pérez, Jorge Luzuriaga y Emilio Jaramillo.

## Qué tiene

| Servicio | Tecnología | Puerto |
|---|---|---|
| nodo1 a nodo4 | Spring Boot (Lamport, Cristian, Berkeley, centralizado, Ricart y Agrawala, Token Ring, Bully, Anillo, bizantinos) | 9081 a 9084 |
| servidor-tiempo | Spring Boot (Cristian) | sin puerto |
| servicio-monitor | Spring Boot, panel web | 9080 |
| simulador-sensores | Node.js, MQTT | sin puerto |
| rabbitmq | RabbitMQ con plugin MQTT | 15673 (panel) |
| postgres | PostgreSQL | sin puerto |

## Cómo ejecutarlo

Se necesita Docker con Docker Compose. La instalación completa, la configuración y los problemas comunes están en `docs/Manual_Tecnico_Semaforos_Inteligentes.docx`.

```
docker compose up --build
```

- Panel de monitoreo: http://localhost:9080
- Panel de RabbitMQ: http://localhost:15673 (usuario `admin`, clave `admin`)
- Logs de los nodos: `docker compose logs -f nodo1 nodo2 nodo3 nodo4`

En `docker-compose.yml` se cambia el algoritmo que se usa al detectar la caída del coordinador (`MODO_ELECCION: bully | anillo`) y el que corrige los relojes cada 30 s (`MODO_RELOJ: berkeley | cristian`).

## Rutas REST de cada nodo

| Ruta | Qué hace |
|---|---|
| `GET /estado` | id, coordinador, Lamport, reloj físico, luz, verde, token |
| `POST /simular/caida` y `/simular/recuperar` | caída simulada del nodo |
| `POST /simular/traidor` | cambia entre leal y traidor para el consenso |
| `POST /reloj/cristian` y `/reloj/berkeley` | sincroniza los relojes (Berkeley solo en el coordinador) |
| `POST /tramo/centralizado`, `/tramo/ricart`, `/tramo/token` | pide el tramo compartido con ese algoritmo |
| `POST /eleccion/bully` y `/eleccion/anillo` | inicia una elección |
| `POST /consenso` | el coordinador inicia el consenso bizantino |

## Pruebas

```
bash pruebas/prueba-algoritmos.sh     # todos los algoritmos en memoria, solo necesita JDK 21
bash pruebas/prueba-concurrencia.sh   # con el sistema levantado
bash pruebas/prueba-fallos.sh         # con el sistema levantado
```

## Estructura

```
docker-compose.yml
rabbitmq/enabled_plugins
nodo-semaforo/        algoritmos/ (reloj, exclusion, eleccion, anillo, consenso), comunicacion/, nodo/
servidor-tiempo/
servicio-monitor/     incluye el panel en src/main/resources/static/index.html
simulador-sensores/
pruebas/
docs/                 documento técnico, manual técnico, avances, diagramas (draw.io) y evidencias
```

## Documentación

- `docs/Documento_Tecnico_Semaforos_Inteligentes.docx`: problema, arquitectura, algoritmos, pruebas y evidencias.
- `docs/Manual_Tecnico_Semaforos_Inteligentes.docx`: instalación, configuración, API REST, pruebas y guía para la demostración.
- `docs/diagramas/diagramas-semaforos.drawio`: arquitectura, colas de RabbitMQ y secuencias de Bully, Ricart y Agrawala, Token Ring y bizantinos (se abre en app.diagrams.net).
- `docs/evidencias/`: capturas de las pruebas en Docker.
