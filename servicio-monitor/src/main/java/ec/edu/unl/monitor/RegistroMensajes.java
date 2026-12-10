package ec.edu.unl.monitor;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

import java.time.LocalTime;
import java.time.format.DateTimeFormatter;
import java.util.Deque;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Recibe la copia de todos los mensajes, los guarda en PostgreSQL y deja los últimos 500 en memoria
 * para el panel. También revisa que nunca haya dos nodos a la vez en el tramo compartido y guarda
 * el historial del sistema: cambios de coordinador, decisiones del consenso y accesos al tramo.
 * Los mensajes ESTADO que publica cada nodo no se guardan: solo se recuerda el último de cada nodo.
 */
@Component
public class RegistroMensajes {

    private static final Logger log = LoggerFactory.getLogger(RegistroMensajes.class);
    private static final int MAXIMO_EN_MEMORIA = 500;
    private static final DateTimeFormatter HORA = DateTimeFormatter.ofPattern("HH:mm:ss.SSS");

    private final ObjectMapper mapper = new ObjectMapper();
    private final JdbcTemplate jdbc;
    private final AtomicLong secuencia = new AtomicLong();
    private final Deque<Map<String, Object>> ultimos = new ConcurrentLinkedDeque<>();
    private final Deque<String> alertas = new ConcurrentLinkedDeque<>();
    private final Set<Integer> enTramo = new TreeSet<>();
    private final Map<String, Long> contadorPorTipo = new LinkedHashMap<>();
    // nodo -> último estado publicado y la hora en que llegó
    private final Map<Integer, Map<String, Object>> estados = new ConcurrentHashMap<>();
    private final Map<Integer, Long> horaEstado = new ConcurrentHashMap<>();
    private Integer ultimoCoordinador = null;

    public RegistroMensajes(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    @RabbitListener(queues = "#{colaMonitor.name}")
    public void recibir(Message mensaje) {
        Map<?, ?> m;
        try {
            m = mapper.readValue(mensaje.getBody(), Map.class);
        } catch (Exception e) {
            return;
        }
        String tipo = String.valueOf(m.get("tipo"));
        int origen = ((Number) m.get("origen")).intValue();
        int destino = ((Number) m.get("destino")).intValue();
        long lamport = ((Number) m.get("lamport")).longValue();
        Object datos = m.get("datos");
        if ("ESTADO".equals(tipo) && datos instanceof Map<?, ?> d) {
            Map<String, Object> estado = new LinkedHashMap<>();
            d.forEach((k, v) -> estado.put(String.valueOf(k), v));
            estados.put(origen, estado);
            horaEstado.put(origen, System.currentTimeMillis());
            return;
        }
        String datosTexto;
        try {
            datosTexto = mapper.writeValueAsString(datos);
        } catch (Exception e) {
            datosTexto = String.valueOf(datos);
        }

        Map<String, Object> fila = new LinkedHashMap<>();
        fila.put("id", secuencia.incrementAndGet());
        fila.put("hora", LocalTime.now().format(HORA));
        fila.put("tipo", tipo);
        fila.put("origen", origen);
        fila.put("destino", destino == 0 ? "todos" : String.valueOf(destino));
        fila.put("lamport", lamport);
        fila.put("datos", datosTexto);
        ultimos.addLast(fila);
        while (ultimos.size() > MAXIMO_EN_MEMORIA) {
            ultimos.pollFirst();
        }
        synchronized (contadorPorTipo) {
            contadorPorTipo.merge(tipo, 1L, Long::sum);
        }

        try {
            jdbc.update("INSERT INTO mensajes (tipo, origen, destino, lamport, datos) VALUES (?, ?, ?, ?, ?)",
                    tipo, origen, destino, lamport, datosTexto);
        } catch (Exception e) {
            log.warn("No se pudo guardar en PostgreSQL: {}", e.getMessage());
        }

        if (datos instanceof Map<?, ?> d) {
            switch (tipo) {
                case "SECCION_CRITICA" ->
                        revisarTramo(origen, String.valueOf(d.get("accion")), String.valueOf(d.get("algoritmo")));
                case "COORDINADOR", "ANILLO_COORDINADOR" ->
                        registrarCoordinador(((Number) d.get("coordinador")).intValue(),
                                "COORDINADOR".equals(tipo) ? "bully" : "anillo", origen);
                case "BIZ_DECISION" -> guardar("INSERT INTO decisiones_verde (ronda, nodo, segundos) VALUES (?, ?, ?)",
                        ((Number) d.get("ronda")).longValue(), origen, ((Number) d.get("valor")).intValue());
                default -> { }
            }
        }
    }

    /** Solo se guarda cuando el coordinador cambia (el anuncio llega varias veces por elección). */
    private synchronized void registrarCoordinador(int nodo, String algoritmo, int anunciadoPor) {
        if (ultimoCoordinador == null || ultimoCoordinador != nodo) {
            ultimoCoordinador = nodo;
            guardar("INSERT INTO coordinadores (nodo, algoritmo, anunciado_por) VALUES (?, ?, ?)",
                    nodo, algoritmo, anunciadoPor);
        }
    }

    private void guardar(String sql, Object... valores) {
        try {
            jdbc.update(sql, valores);
        } catch (Exception e) {
            log.warn("No se pudo guardar en PostgreSQL: {}", e.getMessage());
        }
    }

    private synchronized void revisarTramo(int nodo, String accion, String algoritmo) {
        if ("entra".equals(accion)) {
            guardar("INSERT INTO accesos_tramo (nodo, algoritmo) VALUES (?, ?)", nodo, algoritmo);
            enTramo.add(nodo);
            if (enTramo.size() > 1) {
                String alerta = LocalTime.now().format(HORA) + " VIOLACIÓN de exclusión mutua (" + algoritmo
                        + "): nodos " + enTramo + " en el tramo a la vez";
                alertas.addFirst(alerta);
                log.error(alerta);
                try {
                    jdbc.update("INSERT INTO alertas (detalle) VALUES (?)", alerta);
                } catch (Exception e) {
                    log.warn("No se pudo guardar la alerta: {}", e.getMessage());
                }
            }
        } else {
            guardar("UPDATE accesos_tramo SET salida = NOW() WHERE nodo = ? AND salida IS NULL", nodo);
            enTramo.remove(nodo);
        }
    }

    /** Último estado de cada nodo; si no publica hace más de 3,5 s se muestra como que no responde. */
    public Map<String, Object> estadoDe(int nodo) {
        Long hora = horaEstado.get(nodo);
        Map<String, Object> e = new LinkedHashMap<>();
        if (hora == null || System.currentTimeMillis() - hora > 3500) {
            e.put("nodo", nodo);
            e.put("alcanzable", false);
            return e;
        }
        e.putAll(estados.get(nodo));
        e.put("alcanzable", true);
        return e;
    }

    public Map<String, Object> historial() {
        Map<String, Object> h = new LinkedHashMap<>();
        h.put("coordinadores", consultar("SELECT to_char(desde, 'HH24:MI:SS') AS hora, nodo, algoritmo, anunciado_por"
                + " FROM coordinadores ORDER BY id DESC LIMIT 8"));
        h.put("decisiones", consultar("SELECT to_char(decidido, 'HH24:MI:SS') AS hora, nodo, segundos"
                + " FROM decisiones_verde ORDER BY id DESC LIMIT 9"));
        h.put("accesos", consultar("SELECT nodo, algoritmo, to_char(entrada, 'HH24:MI:SS.MS') AS entrada,"
                + " to_char(salida, 'HH24:MI:SS.MS') AS salida FROM accesos_tramo ORDER BY id DESC LIMIT 8"));
        return h;
    }

    private List<Map<String, Object>> consultar(String sql) {
        try {
            return jdbc.queryForList(sql);
        } catch (Exception e) {
            return List.of();
        }
    }

    public List<Map<String, Object>> desde(long id) {
        return ultimos.stream()
                .filter(f -> (long) f.get("id") > id)
                .toList();
    }

    public List<String> alertas() {
        return List.copyOf(alertas);
    }

    public synchronized Set<Integer> nodosEnTramo() {
        return new TreeSet<>(enTramo);
    }

    public Map<String, Long> contadorPorTipo() {
        synchronized (contadorPorTipo) {
            return new LinkedHashMap<>(contadorPorTipo);
        }
    }

    public long totalGuardados() {
        try {
            Long total = jdbc.queryForObject("SELECT COUNT(*) FROM mensajes", Long.class);
            return total == null ? 0 : total;
        } catch (Exception e) {
            return -1;
        }
    }
}
