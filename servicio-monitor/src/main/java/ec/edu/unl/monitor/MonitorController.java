package ec.edu.unl.monitor;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.client.SimpleClientHttpRequestFactory;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.client.RestClient;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;

/**
 * API que usa el panel (index.html). Consulta el estado de cada nodo por REST y reenvía
 * las acciones de los botones a los nodos.
 */
@RestController
public class MonitorController {

    // solo se permiten estas rutas desde el panel
    private static final Set<String> RUTAS_PERMITIDAS = Set.of(
            "/simular/caida", "/simular/recuperar", "/simular/traidor",
            "/reloj/cristian", "/reloj/berkeley",
            "/tramo/centralizado", "/tramo/ricart", "/tramo/token",
            "/eleccion/bully", "/eleccion/anillo", "/consenso");

    private final RegistroMensajes registro;
    private final List<Integer> nodos;
    private final String urlNodo;
    private final RestClient http;

    public MonitorController(RegistroMensajes registro,
                             @Value("${monitor.nodos}") String nodos,
                             @Value("${monitor.url-nodo}") String urlNodo) {
        this.registro = registro;
        this.nodos = Arrays.stream(nodos.split(",")).map(String::trim).map(Integer::parseInt).toList();
        this.urlNodo = urlNodo;
        SimpleClientHttpRequestFactory fabrica = new SimpleClientHttpRequestFactory();
        fabrica.setConnectTimeout(800);
        fabrica.setReadTimeout(1500);
        this.http = RestClient.builder().requestFactory(fabrica).build();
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
        List<CompletableFuture<Map<String, Object>>> consultas = new ArrayList<>();
        for (int id : nodos) {
            consultas.add(CompletableFuture.supplyAsync(() -> consultar(id)));
        }
        return consultas.stream().map(CompletableFuture::join).toList();
    }

    @PostMapping("/api/accion")
    public Map<String, Object> accion(@RequestParam int nodo, @RequestParam String ruta) {
        if (!RUTAS_PERMITIDAS.contains(ruta)) {
            return Map.of("error", "ruta no permitida");
        }
        return enviar(nodo, ruta);
    }

    /** Envía la misma acción a todos los nodos al mismo tiempo (prueba de concurrencia). */
    @PostMapping("/api/accion-todos")
    public List<Map<String, Object>> accionTodos(@RequestParam String ruta) {
        if (!RUTAS_PERMITIDAS.contains(ruta)) {
            return List.of(Map.of("error", "ruta no permitida"));
        }
        List<CompletableFuture<Map<String, Object>>> envios = new ArrayList<>();
        for (int id : nodos) {
            envios.add(CompletableFuture.supplyAsync(() -> enviar(id, ruta)));
        }
        return envios.stream().map(CompletableFuture::join).toList();
    }

    private Map<String, Object> consultar(int id) {
        try {
            @SuppressWarnings("unchecked")
            Map<String, Object> estado = http.get().uri(url(id) + "/estado").retrieve().body(Map.class);
            Map<String, Object> e = new LinkedHashMap<>(estado);
            e.put("alcanzable", true);
            return e;
        } catch (Exception ex) {
            return Map.of("nodo", id, "alcanzable", false);
        }
    }

    private Map<String, Object> enviar(int id, String ruta) {
        try {
            @SuppressWarnings("unchecked")
            Map<String, Object> r = http.post().uri(url(id) + ruta).retrieve().body(Map.class);
            Map<String, Object> salida = new LinkedHashMap<>();
            salida.put("nodo", id);
            if (r != null) {
                salida.putAll(r);
            }
            return salida;
        } catch (Exception ex) {
            return Map.of("nodo", id, "error", "no responde");
        }
    }

    private String url(int id) {
        return urlNodo.replace("{id}", String.valueOf(id));
    }
}
