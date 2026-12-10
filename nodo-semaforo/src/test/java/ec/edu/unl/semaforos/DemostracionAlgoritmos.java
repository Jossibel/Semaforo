package ec.edu.unl.semaforos;

import ec.edu.unl.semaforos.algoritmos.exclusion.ExclusionMutua;

import java.util.function.Function;

/**
 * Demostración narrada de todos los algoritmos en la red en memoria. Imprime los mensajes de cada
 * paso para mostrarlos en la sustentación. Se ejecuta con bash pruebas/prueba-algoritmos.sh.
 * Las comprobaciones automáticas (con assert) están en AlgoritmosTest.
 */
public class DemostracionAlgoritmos {

    public static void main(String[] args) {
        try (RedDePrueba red = new RedDePrueba(false, 1, 2, 3, 4)) {
            titulo("ELECCIÓN BULLY INICIAL");
            RedDePrueba.esperar(2500);
            System.out.println("coordinador visto por cada nodo: " + red.coordinadores());
            red.setMostrarLog(true);

            titulo("BERKELEY (lo ejecuta el coordinador 4)");
            desfases(red, "antes");
            red.nodo(4).berkeley.iniciarRonda();
            RedDePrueba.esperar(1200);
            desfases(red, "después");

            titulo("CRISTIAN (cada nodo pide la hora al servidor)");
            red.ids().forEach(id -> red.nodo(id).relojFisico.ajustar((id - 2) * 1500L));
            desfases(red, "antes");
            red.ids().forEach(id -> red.nodo(id).cristian.sincronizar());
            RedDePrueba.esperar(500);
            desfases(red, "después");

            exclusion(red, "CENTRALIZADO", n -> n.centralizado, 2500);
            exclusion(red, "RICART-AGRAWALA", n -> n.ricart, 2500);
            red.setMostrarLog(false);
            red.ids().forEach(id -> red.nodo(id).tokenRing.iniciar());
            RedDePrueba.esperar(300);
            red.setMostrarLog(true);
            exclusion(red, "TOKEN RING", n -> n.tokenRing, 3000);

            titulo("RED INESTABLE: todos pierden el 20 % de los mensajes y tienen 100 ms de retardo");
            red.configurarRedDeTodos(20, 100);
            exclusion(red, "CENTRALIZADO con red inestable", n -> n.centralizado, 6000);
            exclusion(red, "RICART-AGRAWALA con red inestable", n -> n.ricart, 6000);
            exclusion(red, "TOKEN RING con red inestable", n -> n.tokenRing, 6000);
            red.setMostrarLog(false);
            red.configurarRedDeTodos(0, 0);
            RedDePrueba.esperar(1500);
            red.setMostrarLog(true);

            titulo("RICART-AGRAWALA con el nodo 2 caído");
            red.caer(2);
            exclusion(red, "RICART con nodo caído", n -> n.ricart, 8000);
            red.setMostrarLog(false);
            red.recuperar(2);
            RedDePrueba.esperar(1500);
            red.setMostrarLog(true);

            titulo("ELECCIÓN POR ANILLO: cae el nodo 4 y el nodo 1 inicia");
            red.ids().forEach(id -> red.nodo(id).bully.setEleccionAlterna(() -> { }));
            red.caer(4);
            RedDePrueba.esperar(200);
            red.nodo(1).eleccionAnillo.iniciar();
            RedDePrueba.esperar(7000);
            System.out.println("coordinador visto por cada nodo: " + red.coordinadores());
            red.setMostrarLog(false);
            red.ids().forEach(id -> red.nodo(id).bully.setEleccionAlterna(null));
            red.recuperar(4);
            RedDePrueba.esperar(3000);
            System.out.println("vuelve el nodo 4: " + red.coordinadores());
            red.setMostrarLog(true);

            titulo("BIZANTINOS: comandante 4 leal propone 25 s, el nodo 2 es TRAIDOR");
            red.nodo(2).traidor = true;
            red.nodo(4).bizantinos.proponer(25);
            RedDePrueba.esperar(1000);
            verdes(red);

            titulo("BIZANTINOS: el comandante 4 es TRAIDOR");
            red.nodo(2).traidor = false;
            red.nodo(4).traidor = true;
            red.nodo(4).bizantinos.proponer(25);
            RedDePrueba.esperar(1000);
            verdes(red);
        }
        System.exit(0);
    }

    private static void exclusion(RedDePrueba red, String nombre,
                                  Function<NodoDePrueba, ExclusionMutua> algoritmo,
                                  long espera) {
        titulo("EXCLUSIÓN MUTUA: " + nombre + " (los nodos vivos piden el tramo a la vez, 2 veces)");
        red.reiniciarContadoresTramo();
        for (int vuelta = 0; vuelta < 2; vuelta++) {
            red.todosPidenElTramo(algoritmo, 200);
            RedDePrueba.esperar(espera);
        }
        int esperadas = red.vivos().size() * 2;
        boolean bien = red.maximoDentro() == 1 && red.entradas() == esperadas;
        System.out.println("RESULTADO " + nombre + ": entradas=" + red.entradas() + " de " + esperadas
                + ", máximo de nodos dentro a la vez=" + red.maximoDentro() + (bien ? "  -> OK" : "  -> FALLA"));
    }

    private static void desfases(RedDePrueba red, String momento) {
        StringBuilder texto = new StringBuilder(momento + ": ");
        for (int id : red.ids()) {
            texto.append("n").append(id).append("=").append(red.nodo(id).relojFisico.diferenciaConReal()).append("ms  ");
        }
        System.out.println(texto);
    }

    private static void verdes(RedDePrueba red) {
        StringBuilder texto = new StringBuilder();
        for (int id : red.ids()) {
            NodoDePrueba n = red.nodo(id);
            texto.append("n").append(id).append(n.traidor ? "(traidor)" : "").append(" verde=")
                    .append(n.verdeDecidido).append("  ");
        }
        System.out.println(texto);
    }

    private static void titulo(String texto) {
        System.out.println();
        System.out.println("========== " + texto + " ==========");
    }
}
