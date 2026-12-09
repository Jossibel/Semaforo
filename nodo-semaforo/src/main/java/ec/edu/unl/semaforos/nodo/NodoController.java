package ec.edu.unl.semaforos.nodo;

import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.Map;

@RestController
public class NodoController {

    private final Nodo nodo;

    public NodoController(Nodo nodo) {
        this.nodo = nodo;
    }

    @GetMapping("/estado")
    public Map<String, Object> estado() {
        return nodo.estado();
    }

    // ----- simulación de fallos -----

    @PostMapping("/simular/caida")
    public Map<String, Object> caida() {
        nodo.simularCaida();
        return nodo.estado();
    }

    @PostMapping("/simular/recuperar")
    public Map<String, Object> recuperar() {
        nodo.simularRecuperacion();
        return nodo.estado();
    }

    @PostMapping("/simular/traidor")
    public Map<String, Object> traidor() {
        nodo.cambiarTraidor();
        return nodo.estado();
    }

    // ----- relojes -----

    @PostMapping("/reloj/cristian")
    public Map<String, Object> cristian() {
        nodo.sincronizarCristian();
        return Map.of("resultado", "solicitud de hora enviada al servidor de tiempo");
    }

    @PostMapping("/reloj/berkeley")
    public Map<String, Object> berkeley() {
        return Map.of("resultado", nodo.sincronizarBerkeley());
    }

    // ----- exclusión mutua: centralizado | ricart | token -----

    @PostMapping("/tramo/{algoritmo}")
    public Map<String, Object> usarTramo(@PathVariable String algoritmo) {
        return Map.of("resultado", nodo.usarTramo(algoritmo));
    }

    // ----- elección -----

    @PostMapping("/eleccion/bully")
    public Map<String, Object> bully() {
        nodo.eleccionBully();
        return Map.of("resultado", "elección Bully iniciada");
    }

    @PostMapping("/eleccion/anillo")
    public Map<String, Object> anillo() {
        nodo.eleccionAnillo();
        return Map.of("resultado", "elección por Anillo iniciada");
    }

    // ----- consenso -----

    @PostMapping("/consenso")
    public Map<String, Object> consenso() {
        return Map.of("resultado", nodo.iniciarConsenso());
    }
}
