package ec.edu.unl.semaforos.nodo;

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
import ec.edu.unl.semaforos.comunicacion.TipoMensaje;
import ec.edu.unl.semaforos.comunicacion.Transporte;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Nodo controlador de una intersección. Es un proceso independiente (un contenedor).
 * Recibe los mensajes de RabbitMQ, actualiza el reloj de Lamport y se los pasa al algoritmo que corresponde.
 * También atiende los COMANDO que envía el monitor y le publica su ESTADO cada segundo, todo por RabbitMQ.
 */
@Component
public class Nodo implements ApplicationRunner {

    private static final Logger log = LoggerFactory.getLogger(Nodo.class);
    private static final DateTimeFormatter HORA = DateTimeFormatter.ofPattern("HH:mm:ss.SSS")
            .withZone(ZoneId.of("America/Guayaquil"));
    private static final long TIEMPO_EN_TRAMO_MS = 3000;

    private final int miId;
    private final String modoEleccion;
    private final String modoReloj;
    private final RelojLamport lamport;
    private final RelojFisico relojFisico;
    private final Transporte transporte;
    private final ScheduledExecutorService planificador = Executors.newScheduledThreadPool(4);

    private final AlgoritmoBully bully;
    private final EleccionAnillo eleccionAnillo;
    private final AnilloLogico anillo;
    private final AlgoritmoCristian cristian;
    private final AlgoritmoBerkeley berkeley;
    private final ExclusionCentralizada centralizado;
    private final RicartAgrawala ricart;
    private final TokenRing tokenRing;
    private final GeneralesBizantinos bizantinos;
    private final CicloSemaforo semaforo;
    private volatile Luz luzActual = Luz.ROJO;

    // true mientras simulamos que el nodo está caído: no envía ni procesa nada
    private volatile boolean caido = false;
    // true si el nodo se comporta como general traidor en el consenso
    private volatile boolean traidor = false;
    private volatile int vehiculos = 0;
    private volatile String enTramo = null;
    private volatile int perdidaRed = 0;
    private volatile long retardoRed = 0;

    public Nodo(@Value("${nodo.id}") int miId,
                @Value("${nodo.lista}") String lista,
                @Value("${nodo.modo-eleccion}") String modoEleccion,
                @Value("${nodo.modo-reloj}") String modoReloj,
                RelojLamport lamport,
                Transporte transporte) {
        this.miId = miId;
        this.modoEleccion = modoEleccion;
        this.modoReloj = modoReloj;
        this.lamport = lamport;
        this.transporte = transporte;
        List<Integer> nodos = Arrays.stream(lista.split(",")).map(String::trim).map(Integer::parseInt).toList();

        // cada reloj físico arranca desfasado: nodo1 -3 s, nodo2 -1 s, nodo3 +1 s, nodo4 +3 s,
        // y se adelanta o atrasa por segundo: nodo1 -30 ms, nodo2 -10 ms, nodo3 +10 ms, nodo4 +30 ms
        this.relojFisico = new RelojFisico((miId * 2000L) - 5000L, (miId - 2.5) * 20.0);
        this.semaforo = new CicloSemaforo(nodos.indexOf(miId));

        this.bully = new AlgoritmoBully(miId, nodos, transporte, planificador, this::registrar, 2000, 5000, 6000);
        this.anillo = new AnilloLogico(miId, nodos, transporte, planificador, this::registrar, 700);
        this.eleccionAnillo = new EleccionAnillo(miId, anillo, bully::establecerCoordinador, this::registrar);
        if ("anillo".equalsIgnoreCase(modoEleccion)) {
            bully.setEleccionAlterna(eleccionAnillo::iniciar);
        }
        this.cristian = new AlgoritmoCristian(transporte, relojFisico, this::registrar);
        this.berkeley = new AlgoritmoBerkeley(miId, transporte, relojFisico, planificador, this::registrar, 2000, 10000);
        this.centralizado = new ExclusionCentralizada(miId, transporte, bully::getCoordinador, planificador,
                this::registrar, 3000, 10000);
        this.ricart = new RicartAgrawala(miId, nodos, transporte, lamport, planificador, this::registrar, 2000);
        this.tokenRing = new TokenRing(miId, anillo, planificador, this::registrar, 1000, 30000);
        this.bizantinos = new GeneralesBizantinos(miId, nodos, transporte, planificador, this::registrar,
                () -> traidor, this::aplicarVerde, 3000);
    }

    @Override
    public void run(ApplicationArguments args) {
        log.info("Nodo {} iniciado. Elección por {}, relojes por {}. Reloj físico desfasado {} ms",
                miId, modoEleccion, modoReloj, relojFisico.diferenciaConReal());
        planificador.scheduleAtFixedRate(() -> seguro(bully::revisarLatido), 5, 2, TimeUnit.SECONDS);
        planificador.scheduleAtFixedRate(() -> seguro(this::tareaSemaforo), 1000, 200, TimeUnit.MILLISECONDS);
        // el estado se publica también con el nodo caído en la simulación, para que el panel lo muestre
        planificador.scheduleAtFixedRate(this::publicarEstado, 2, 1, TimeUnit.SECONDS);
        planificador.schedule(() -> seguro(tokenRing::iniciar), 10, TimeUnit.SECONDS);
        planificador.scheduleAtFixedRate(() -> seguro(this::tareasPeriodicas), 20, 5, TimeUnit.SECONDS);
    }

    private long contadorPeriodico = 0;

    /** Cada 5 s. El coordinador revisa el token; cada 30 s se sincronizan relojes y cada 60 s hay consenso. */
    private void tareasPeriodicas() {
        contadorPeriodico++;
        boolean soyCoordinador = esCoordinador();
        if (soyCoordinador) {
            tokenRing.revisarPerdida();
        }
        if (contadorPeriodico % 6 == 0) {
            if ("cristian".equalsIgnoreCase(modoReloj)) {
                cristian.sincronizar();
            } else if (soyCoordinador) {
                berkeley.iniciarRonda();
            }
        }
        if (contadorPeriodico % 12 == 0 && soyCoordinador) {
            iniciarConsenso();
        }
    }

    public void procesar(Mensaje m) {
        if (m.tipo() == TipoMensaje.COMANDO) {
            // las órdenes del panel se atienden aunque el nodo esté caído (así se puede recuperar)
            atenderComando(m);
            return;
        }
        if (caido || m.origen() == miId) {
            return;
        }
        long marca = lamport.alRecibir(m.lamport());
        if (!m.tipo().esFrecuente()) {
            log.info("[L={}] RECIBO {} de nodo {} (marca del emisor L={}) {}", marca, m.tipo(), m.origen(),
                    m.lamport(), m.datos());
        }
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

    /** Órdenes que llegan del monitor por RabbitMQ. Son las mismas acciones que tiene la API REST. */
    private void atenderComando(Mensaje m) {
        String accion = String.valueOf(m.datos().get("accion"));
        log.info("COMANDO del monitor: {} {}", accion, m.datos());
        try {
            String resultado = switch (accion) {
                case "caida" -> { simularCaida(); yield "nodo caído"; }
                case "recuperar" -> { simularRecuperacion(); yield "nodo recuperado"; }
                case "traidor" -> cambiarTraidor() ? "ahora es traidor" : "ahora es leal";
                case "red" -> configurarRed(m.entero("perdida"), m.numero("retardo"));
                case "cristian" -> { sincronizarCristian(); yield "solicitud de hora enviada"; }
                case "berkeley" -> sincronizarBerkeley();
                case "tramo-centralizado" -> usarTramo("centralizado");
                case "tramo-ricart" -> usarTramo("ricart");
                case "tramo-token" -> usarTramo("token");
                case "eleccion-bully" -> { eleccionBully(); yield "elección Bully iniciada"; }
                case "eleccion-anillo" -> { eleccionAnillo(); yield "elección por Anillo iniciada"; }
                case "consenso" -> iniciarConsenso();
                default -> "acción desconocida";
            };
            log.info("COMANDO {}: {}", accion, resultado);
        } catch (Exception e) {
            log.warn("No se pudo ejecutar el comando {}: {}", accion, e.getMessage());
        }
    }

    // ---------- acciones que se disparan desde la API REST o desde un COMANDO ----------

    public String usarTramo(String algoritmo) {
        ExclusionMutua em = switch (algoritmo) {
            case "centralizado" -> centralizado;
            case "ricart" -> ricart;
            case "token" -> tokenRing;
            default -> null;
        };
        if (em == null) {
            return "algoritmo desconocido: " + algoritmo;
        }
        if (caido) {
            return "el nodo está caído";
        }
        em.solicitar(() -> {
            if (enTramo != null) {
                log.error("¡VIOLACIÓN! ya estaba en el tramo con {}", enTramo);
            }
            enTramo = em.nombre();
            // mientras está en el tramo, la intersección da verde hacia el tramo compartido
            semaforo.forzarVerde(relojFisico.ahora() + TIEMPO_EN_TRAMO_MS);
            long l = lamport.eventoLocal();
            log.info("[L={}] >>> ENTRO al tramo compartido ({})", l, em.nombre());
            transporte.avisarMonitor(TipoMensaje.SECCION_CRITICA, Map.of("accion", "entra", "algoritmo", em.nombre()));
            planificador.schedule(() -> {
                long l2 = lamport.eventoLocal();
                log.info("[L={}] <<< SALGO del tramo compartido ({})", l2, em.nombre());
                enTramo = null;
                semaforo.quitarVerdeForzado();
                transporte.avisarMonitor(TipoMensaje.SECCION_CRITICA, Map.of("accion", "sale", "algoritmo", em.nombre()));
                em.liberar();
            }, TIEMPO_EN_TRAMO_MS, TimeUnit.MILLISECONDS);
        });
        return "solicitud enviada con " + em.nombre();
    }

    public void sincronizarCristian() {
        cristian.sincronizar();
    }

    public String sincronizarBerkeley() {
        if (!esCoordinador()) {
            return "solo el coordinador (nodo " + bully.getCoordinador() + ") ejecuta Berkeley";
        }
        berkeley.iniciarRonda();
        return "ronda de Berkeley iniciada";
    }

    public void eleccionBully() {
        bully.iniciarEleccion();
    }

    public void eleccionAnillo() {
        eleccionAnillo.iniciar();
    }

    public String iniciarConsenso() {
        if (!esCoordinador()) {
            return "solo el coordinador (nodo " + bully.getCoordinador() + ") es el comandante";
        }
        // propuesta: 10 s base + 1 s por cada 2 vehículos que mide el sensor de esta intersección
        int propuesta = Math.min(60, 10 + vehiculos / 2);
        bizantinos.proponer(propuesta);
        return "consenso iniciado con propuesta de " + propuesta + " s";
    }

    public void simularCaida() {
        log.warn("*** Nodo {} CAÍDO (simulación) ***", miId);
        caido = true;
        transporte.silenciar(true);
    }

    public void simularRecuperacion() {
        log.warn("*** Nodo {} RECUPERADO, inicia elección ***", miId);
        caido = false;
        transporte.silenciar(false);
        bully.reiniciar();
    }

    public String configurarRed(int perdidaPorcentaje, long retardoMs) {
        transporte.configurarRed(perdidaPorcentaje, retardoMs);
        perdidaRed = perdidaPorcentaje;
        retardoRed = retardoMs;
        return "red con " + perdidaPorcentaje + " % de pérdida y " + retardoMs + " ms de retardo";
    }

    public boolean cambiarTraidor() {
        traidor = !traidor;
        log.warn("*** Nodo {} ahora es {} en el consenso ***", miId, traidor ? "TRAIDOR" : "LEAL");
        return traidor;
    }

    public void actualizarVehiculos(int cantidad) {
        this.vehiculos = cantidad;
    }

    public Map<String, Object> estado() {
        Integer coord = bully.getCoordinador();
        Map<String, Object> e = new LinkedHashMap<>();
        e.put("nodo", miId);
        e.put("caido", caido);
        e.put("traidor", traidor);
        e.put("coordinador", coord == null ? "ninguno" : coord);
        e.put("soyCoordinador", esCoordinador());
        e.put("modoEleccion", modoEleccion);
        e.put("modoReloj", modoReloj);
        e.put("lamport", lamport.valor());
        e.put("relojFisico", HORA.format(Instant.ofEpochMilli(relojFisico.ahora())));
        e.put("desfaseMs", relojFisico.diferenciaConReal());
        long ahora = relojFisico.ahora();
        e.put("luz", luzActual.name());
        e.put("segundoDelCiclo", semaforo.segundoDelCiclo(ahora));
        e.put("verdeForzado", semaforo.verdeForzado(ahora));
        e.put("segundosVerde", semaforo.getSegundosVerde());
        e.put("vehiculos", vehiculos);
        e.put("tieneToken", tokenRing.tieneToken());
        e.put("enTramo", enTramo == null ? "no" : enTramo);
        e.put("perdidaRed", perdidaRed);
        e.put("retardoRed", retardoRed);
        return e;
    }

    // ---------- auxiliares ----------

    private boolean esCoordinador() {
        Integer c = bully.getCoordinador();
        return c != null && c == miId;
    }

    private void aplicarVerde(int segundos) {
        semaforo.setSegundosVerde(segundos);
    }

    /** Cada 200 ms calcula la luz con el reloj físico y avisa si cambió. */
    private void tareaSemaforo() {
        Luz nueva = semaforo.luzEn(relojFisico.ahora());
        if (nueva != luzActual) {
            Luz anterior = luzActual;
            luzActual = nueva;
            long marca = lamport.eventoLocal();
            log.info("[L={}] Intersección {}: {} -> {}", marca, miId, anterior, nueva);
            transporte.difundir(TipoMensaje.CAMBIO_LUZ, Map.of("luz", nueva.name()));
        }
    }

    private void publicarEstado() {
        try {
            transporte.publicarEstado(estado());
        } catch (Exception ex) {
            log.warn("No se pudo publicar el estado: {}", ex.getMessage());
        }
    }

    private void registrar(String texto) {
        if (caido) {
            return;
        }
        log.info("[L={}] {}", lamport.valor(), texto);
    }

    private void seguro(Runnable tarea) {
        if (caido) {
            return;
        }
        try {
            tarea.run();
        } catch (Exception ex) {
            log.warn("Error en tarea periódica: {}", ex.getMessage());
        }
    }
}
