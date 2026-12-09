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
import java.util.ArrayList;
import java.util.Deque;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Recibe la copia de todos los mensajes, los guarda en PostgreSQL y deja los últimos 500 en memoria
 * para el panel. También revisa que nunca haya dos nodos a la vez en el tramo compartido.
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

        if ("SECCION_CRITICA".equals(tipo) && datos instanceof Map<?, ?> d) {
            revisarTramo(origen, String.valueOf(d.get("accion")), String.valueOf(d.get("algoritmo")));
        }
    }

    private synchronized void revisarTramo(int nodo, String accion, String algoritmo) {
        if ("entra".equals(accion)) {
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
            enTramo.remove(nodo);
        }
    }

    public List<Map<String, Object>> desde(long id) {
        List<Map<String, Object>> lista = new ArrayList<>();
        for (Map<String, Object> f : ultimos) {
            if ((long) f.get("id") > id) {
                lista.add(f);
            }
        }
        return lista;
    }

    public List<String> alertas() {
        return new ArrayList<>(alertas);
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
