package ec.edu.unl.semaforos;

import ec.edu.unl.semaforos.algoritmos.anillo.AnilloLogico;
import ec.edu.unl.semaforos.algoritmos.consenso.GeneralesBizantinos;
import ec.edu.unl.semaforos.algoritmos.eleccion.AlgoritmoBully;
import ec.edu.unl.semaforos.algoritmos.eleccion.EleccionAnillo;
import ec.edu.unl.semaforos.algoritmos.exclusion.ExclusionCentralizada;
import ec.edu.unl.semaforos.algoritmos.exclusion.ExclusionMutua;
import ec.edu.unl.semaforos.algoritmos.exclusion.RicartAgrawala;
import ec.edu.unl.semaforos.algoritmos.exclusion.TokenRing;
import ec.edu.unl.semaforos.algoritmos.reloj.AlgoritmoBerkeley;
import ec.edu.unl.semaforos.algoritmos.reloj.AlgoritmoCristian;
import ec.edu.unl.semaforos.algoritmos.reloj.RelojFisico;
import ec.edu.unl.semaforos.algoritmos.reloj.RelojLamport;
import ec.edu.unl.semaforos.comunicacion.Mensaje;
import ec.edu.unl.semaforos.comunicacion.RedSimulada;
import ec.edu.unl.semaforos.comunicacion.TipoMensaje;
import ec.edu.unl.semaforos.comunicacion.Transporte;

import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

/**
 * Un nodo de la red de prueba. Arma los mismos algoritmos que la clase Nodo del microservicio,
 * con tiempos más cortos para que las pruebas no tarden. Sus mensajes pasan por RedSimulada.
 */
public class NodoDePrueba {

    final int id;
    final RelojLamport lamport = new RelojLamport();
    final RelojFisico relojFisico;
    final RedSimulada red;
    final AlgoritmoBully bully;
    final AnilloLogico anillo;
    final EleccionAnillo eleccionAnillo;
    final AlgoritmoCristian cristian;
    final AlgoritmoBerkeley berkeley;
    final ExclusionCentralizada centralizado;
    final RicartAgrawala ricart;
    final TokenRing tokenRing;
    final GeneralesBizantinos bizantinos;
    volatile boolean traidor = false;
    volatile int verdeDecidido = 0;

    private final RedDePrueba redDePrueba;
    private final ScheduledExecutorService planificador = Executors.newScheduledThreadPool(2);

    NodoDePrueba(RedDePrueba redDePrueba, int id, List<Integer> ids) {
        this.redDePrueba = redDePrueba;
        this.id = id;
        // mismo desfase inicial que en el microservicio, pero sin deriva para que la prueba sea repetible
        this.relojFisico = new RelojFisico(id * 2000L - 5000L, 0);
        Consumer<String> registro = texto -> redDePrueba.log("  [n" + id + " L=" + lamport.valor() + "] " + texto);
        this.red = new RedSimulada(planificador, registro, id);
        Transporte transporte = new Transporte() {
            @Override
            public void enviar(int destino, TipoMensaje tipo, Map<String, Object> datos) {
                if (redDePrueba.estaCaido(id)) {
                    return;
                }
                Mensaje m = new Mensaje(tipo, id, destino, lamport.alEnviar(), datos);
                red.enviar(tipo + " para el nodo " + destino, () -> redDePrueba.entregar(m, destino));
            }

            @Override
            public void difundir(TipoMensaje tipo, Map<String, Object> datos) {
                if (redDePrueba.estaCaido(id)) {
                    return;
                }
                Mensaje m = new Mensaje(tipo, id, Mensaje.TODOS, lamport.alEnviar(), datos);
                red.enviar(tipo + " para todos", () -> redDePrueba.difundir(m));
            }
        };
        this.bully = new AlgoritmoBully(id, ids, transporte, planificador, registro, 300, 800, 1500);
        this.anillo = new AnilloLogico(id, ids, transporte, planificador, registro, 300);
        this.eleccionAnillo = new EleccionAnillo(id, anillo, bully::establecerCoordinador, registro);
        this.cristian = new AlgoritmoCristian(transporte, relojFisico, registro);
        this.berkeley = new AlgoritmoBerkeley(id, transporte, relojFisico, planificador, registro, 500, 10000);
        this.centralizado = new ExclusionCentralizada(id, transporte, bully::getCoordinador, planificador, registro,
                600, 2000);
        this.ricart = new RicartAgrawala(id, ids, transporte, lamport, planificador, registro, 500);
        this.tokenRing = new TokenRing(id, anillo, planificador, registro, 100, 15000);
        this.bizantinos = new GeneralesBizantinos(id, ids, transporte, planificador, registro,
                () -> traidor, valor -> verdeDecidido = valor, 600);
    }

    void procesar(Mensaje m) {
        lamport.alRecibir(m.lamport());
        switch (m.tipo()) {
            case ELECCION, OK, COORDINADOR, LATIDO -> bully.recibir(m);
            case ANILLO_ELECCION, ANILLO_COORDINADOR -> {
                if (anillo.confirmarRecepcion(m)) {
                    eleccionAnillo.recibir(m);
                }
            }
            case TOKEN -> {
                if (anillo.confirmarRecepcion(m)) {
                    tokenRing.recibir(m);
                }
            }
            case ACK_ANILLO -> anillo.recibirAck(m);
            case RESPUESTA_HORA -> cristian.recibir(m);
            case BERKELEY_SOLICITUD, BERKELEY_RESPUESTA, BERKELEY_AJUSTE -> berkeley.recibir(m);
            case CENT_SOLICITUD, CENT_CONCEDIDO, CENT_LIBERAR -> centralizado.recibir(m);
            case RA_SOLICITUD, RA_RESPUESTA, RA_DIFERIDO -> ricart.recibir(m);
            case BIZ_ORDEN, BIZ_REENVIO -> bizantinos.recibir(m);
            default -> { }
        }
    }

    void usarTramo(ExclusionMutua algoritmo, long msDentro) {
        algoritmo.solicitar(() -> {
            redDePrueba.entraAlTramo(id, algoritmo.nombre());
            planificador.schedule(() -> {
                redDePrueba.saleDelTramo(id);
                algoritmo.liberar();
            }, msDentro, TimeUnit.MILLISECONDS);
        });
    }

    void cerrar() {
        planificador.shutdownNow();
    }
}
