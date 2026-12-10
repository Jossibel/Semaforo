package ec.edu.unl.monitor;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * API que usa el panel (index.html). El monitor no llama a los nodos: el estado de cada nodo llega
 * por RabbitMQ (mensajes ESTADO) y las acciones de los botones salen por RabbitMQ como mensajes COMANDO.
 */
@RestController
public class MonitorController {

    public static final int MI_ID = 200;

    // solo se permiten estas acciones desde el panel
    private static final Set<String> ACCIONES = Set.of(
            "caida", "recuperar", "traidor", "red",
            "cristian", "berkeley",
            "tramo-centralizado", "tramo-ricart", "tramo-token",
            "eleccion-bully", "eleccion-anillo", "consenso");

    private final RegistroMensajes registro;
    private final RabbitTemplate rabbit;
    private final List<Integer> nodos;
    private final ObjectMapper mapper = new ObjectMapper();

    public MonitorController(RegistroMensajes registro, RabbitTemplate rabbit,
                             @Value("${monitor.nodos}") String nodos) {
        this.registro = registro;
        this.rabbit = rabbit;
        this.nodos = Arrays.stream(nodos.split(",")).map(String::trim).map(Integer::parseInt).toList();
    }

    @GetMapping("/api/mensajes")
    public List<Map<String, Object>> mensajes(@RequestParam(defaultValue = "0") long desde) {
        return registro.desde(desde);
    }

    @GetMapping("/api/resumen")
    public Map<String, Object> resumen() {
        Map<String, Object> r = new LinkedHashMap<>();
        r.put("alertas", registro.alertas());
        r.put("enTramo", registro.nodosEnTramo());
        r.put("porTipo", registro.contadorPorTipo());
        r.put("guardadosEnBD", registro.totalGuardados());
        return r;
    }

    @GetMapping("/api/nodos")
    public List<Map<String, Object>> estadoNodos() {
        return nodos.stream().map(registro::estadoDe).toList();
    }

    @GetMapping("/api/historial")
    public Map<String, Object> historial() {
        return registro.historial();
    }

    /** nodo = 0 envía la acción a todos los nodos a la vez (prueba de concurrencia). */
    @PostMapping("/api/accion")
    public Map<String, Object> accion(@RequestParam int nodo, @RequestParam String accion,
                                      @RequestParam(defaultValue = "0") int perdida,
                                      @RequestParam(defaultValue = "0") long retardo) throws Exception {
        if (!ACCIONES.contains(accion)) {
            return Map.of("error", "acción no permitida");
        }
        Map<String, Object> datos = new LinkedHashMap<>();
        datos.put("accion", accion);
        if ("red".equals(accion)) {
            datos.put("perdida", perdida);
            datos.put("retardo", retardo);
        }
        Map<String, Object> comando = new LinkedHashMap<>();
        comando.put("tipo", "COMANDO");
        comando.put("origen", MI_ID);
        comando.put("destino", nodo);
        comando.put("lamport", 0);
        comando.put("datos", datos);

        MessageProperties propiedades = new MessageProperties();
        propiedades.setContentType(MessageProperties.CONTENT_TYPE_JSON);
        propiedades.setContentEncoding("UTF-8");
        String clave = nodo == 0 ? "todos" : "nodo." + nodo;
        rabbit.send(MonitorApplication.EXCHANGE, clave, new Message(mapper.writeValueAsBytes(comando), propiedades));
        return Map.of("resultado", "COMANDO " + accion + " enviado " + (nodo == 0 ? "a todos" : "al nodo " + nodo));
    }
}
