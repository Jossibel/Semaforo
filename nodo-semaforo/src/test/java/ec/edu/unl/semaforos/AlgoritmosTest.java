package ec.edu.unl.semaforos;

import ec.edu.unl.semaforos.algoritmos.exclusion.ExclusionMutua;
import ec.edu.unl.semaforos.algoritmos.reloj.RelojLamport;
import ec.edu.unl.semaforos.comunicacion.RedSimulada;
import ec.edu.unl.semaforos.nodo.CicloSemaforo;
import ec.edu.unl.semaforos.nodo.Luz;
import org.junit.jupiter.api.Test;

import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import java.util.function.Function;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Pruebas de los algoritmos con 4 nodos en la red en memoria (RedDePrueba).
 * Se corren con: mvn test (dentro de nodo-semaforo).
 */
class AlgoritmosTest {

    // ---------- piezas sueltas ----------

    @Test
    void lamportTomaElMayorYSumaUno() {
        RelojLamport reloj = new RelojLamport();
        reloj.eventoLocal();
        assertEquals(2, reloj.alEnviar());
        assertEquals(11, reloj.alRecibir(10));
        assertEquals(12, reloj.alRecibir(3));
    }

    @Test
    void redSimuladaPierdeLosMensajesSegunElPorcentaje() {
        ScheduledExecutorService planificador = Executors.newSingleThreadScheduledExecutor();
        RedSimulada red = new RedSimulada(planificador, texto -> { }, 1);
        AtomicInteger enviados = new AtomicInteger();
        red.configurar(100, 0);
        for (int i = 0; i < 50; i++) {
            red.enviar("prueba", enviados::incrementAndGet);
        }
        assertEquals(0, enviados.get());
        red.configurar(0, 0);
        for (int i = 0; i < 50; i++) {
            red.enviar("prueba", enviados::incrementAndGet);
        }
        assertEquals(50, enviados.get());
        planificador.shutdownNow();
    }

    @Test
    void cicloDelSemaforoFormaLaOndaVerde() {
        CicloSemaforo primera = new CicloSemaforo(0);
        CicloSemaforo segunda = new CicloSemaforo(1);
        long inicio = 1_000_000_000L - Math.floorMod(1_000_000_000L, 25_000L); // inicio de un ciclo de 25 s
        assertEquals(Luz.VERDE, primera.luzEn(inicio));
        assertEquals(Luz.ROJO, segunda.luzEn(inicio));
        // la segunda intersección se pone en verde 5 s después que la primera
        assertEquals(Luz.VERDE, segunda.luzEn(inicio + CicloSemaforo.DESFASE_ONDA_MS));
        assertEquals(0, segunda.segundoDelCiclo(inicio + CicloSemaforo.DESFASE_ONDA_MS));
        // si su reloj se atrasa 6 s, la segunda todavía está en rojo cuando debía estar en verde
        assertEquals(Luz.ROJO, segunda.luzEn(inicio + CicloSemaforo.DESFASE_ONDA_MS - 6000));
        // en el tramo compartido el verde queda forzado
        segunda.forzarVerde(inicio + 3000);
        assertEquals(Luz.VERDE, segunda.luzEn(inicio));
    }

    // ---------- relojes ----------

    @Test
    void berkeleyYCristianAcercanLosRelojes() {
        try (RedDePrueba red = new RedDePrueba(false, 1, 2, 3, 4)) {
            esperarHasta(() -> red.coordinadoresDeLosVivos().equals(Set.of(4)), 5000);
            red.nodo(4).berkeley.iniciarRonda();
            RedDePrueba.esperar(1200);
            red.vivos().forEach(n -> assertTrue(Math.abs(n.relojFisico.diferenciaConReal()) < 100,
                    "Berkeley: el nodo " + n.id + " quedó a " + n.relojFisico.diferenciaConReal() + " ms"));

            red.vivos().forEach(n -> n.relojFisico.ajustar(2000));
            red.vivos().forEach(n -> n.cristian.sincronizar());
            RedDePrueba.esperar(600);
            red.vivos().forEach(n -> assertTrue(Math.abs(n.relojFisico.diferenciaConReal()) < 100,
                    "Cristian: el nodo " + n.id + " quedó a " + n.relojFisico.diferenciaConReal() + " ms"));
        }
    }

    // ---------- elección ----------

    @Test
    void bullyEligeAlMayorYVuelveAElegirCuandoCae() {
        try (RedDePrueba red = new RedDePrueba(false, 1, 2, 3, 4)) {
            esperarHasta(() -> red.coordinadoresDeLosVivos().equals(Set.of(4)), 5000);
            red.caer(4);
            esperarHasta(() -> red.coordinadoresDeLosVivos().equals(Set.of(3)), 6000);
            red.recuperar(4);
            esperarHasta(() -> red.coordinadoresDeLosVivos().equals(Set.of(4)), 6000);
        }
    }

    @Test
    void anilloEligeAlMayorQueSigueVivo() {
        try (RedDePrueba red = new RedDePrueba(false, 1, 2, 3, 4)) {
            esperarHasta(() -> red.coordinadoresDeLosVivos().equals(Set.of(4)), 5000);
            red.ids().forEach(id -> red.nodo(id).bully.setEleccionAlterna(() -> { }));
            red.caer(4);
            red.nodo(1).eleccionAnillo.iniciar();
            esperarHasta(() -> red.coordinadoresDeLosVivos().equals(Set.of(3)), 8000);
        }
    }

    // ---------- exclusión mutua ----------

    @Test
    void losTresAlgoritmosDeExclusionNuncaDejanDosNodosEnElTramo() {
        try (RedDePrueba red = prepararTokenRing()) {
            comprobarExclusion(red, n -> n.centralizado, 8);
            comprobarExclusion(red, n -> n.ricart, 8);
            comprobarExclusion(red, n -> n.tokenRing, 8);
        }
    }

    @Test
    void laExclusionAguantaUnaRedQuePierdeElVeintePorCiento() {
        try (RedDePrueba red = prepararTokenRing()) {
            red.configurarRedDeTodos(20, 100);
            comprobarExclusion(red, n -> n.centralizado, 8);
            comprobarExclusion(red, n -> n.ricart, 8);
            comprobarExclusion(red, n -> n.tokenRing, 8);
        }
    }

    @Test
    void ricartSigueFuncionandoConUnNodoCaido() {
        try (RedDePrueba red = new RedDePrueba(false, 1, 2, 3, 4)) {
            esperarHasta(() -> red.coordinadoresDeLosVivos().equals(Set.of(4)), 5000);
            red.caer(2);
            comprobarExclusion(red, n -> n.ricart, 6);
        }
    }

    // ---------- consenso ----------

    @Test
    void losTenientesLealesLleganAlMismoValorConUnTraidor() {
        try (RedDePrueba red = new RedDePrueba(false, 1, 2, 3, 4)) {
            red.nodo(2).traidor = true;
            red.nodo(4).bizantinos.proponer(25);
            RedDePrueba.esperar(1200);
            assertEquals(25, red.nodo(1).verdeDecidido);
            assertEquals(25, red.nodo(3).verdeDecidido);

            red.nodo(2).traidor = false;
            red.nodo(4).traidor = true;
            red.nodo(4).bizantinos.proponer(25);
            RedDePrueba.esperar(1200);
            int valor = red.nodo(1).verdeDecidido;
            assertEquals(valor, red.nodo(2).verdeDecidido);
            assertEquals(valor, red.nodo(3).verdeDecidido);
        }
    }

    // ---------- auxiliares ----------

    private static RedDePrueba prepararTokenRing() {
        RedDePrueba red = new RedDePrueba(false, 1, 2, 3, 4);
        esperarHasta(() -> red.coordinadoresDeLosVivos().equals(Set.of(4)), 5000);
        red.ids().forEach(id -> red.nodo(id).tokenRing.iniciar());
        return red;
    }

    /** Dos vueltas en las que todos los nodos vivos piden el tramo a la vez. */
    private static void comprobarExclusion(RedDePrueba red, Function<NodoDePrueba, ExclusionMutua> algoritmo,
                                           int entradasEsperadas) {
        red.reiniciarContadoresTramo();
        red.todosPidenElTramo(algoritmo, 200);
        esperarHasta(() -> red.entradas() >= entradasEsperadas / 2, 15000);
        red.todosPidenElTramo(algoritmo, 200);
        esperarHasta(() -> red.entradas() >= entradasEsperadas, 15000);
        assertEquals(1, red.maximoDentro(), "hubo más de un nodo en el tramo a la vez");
    }

    private static void esperarHasta(BooleanSupplier condicion, long maximoMs) {
        long limite = System.currentTimeMillis() + maximoMs;
        while (!condicion.getAsBoolean()) {
            assertTrue(System.currentTimeMillis() < limite, "no se cumplió la condición en " + maximoMs + " ms");
            RedDePrueba.esperar(50);
        }
        RedDePrueba.esperar(300);
    }
}
