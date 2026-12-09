package ec.edu.unl.semaforos;

import ec.edu.unl.semaforos.algoritmos.exclusion.ExclusionMutua;

import java.util.function.Function;

/**
 * Prueba de estrés de la exclusión mutua con red inestable: en cada ronda los 4 nodos piden el tramo
 * a la vez con 20 % de mensajes perdidos y 100 ms de retardo. Cuenta las rondas en las que hubo más de
 * un nodo dentro (violaciones) y las que no terminaron en el tiempo de espera.
 * Uso: bash pruebas/prueba-estres.sh [rondas]
 */
public class PruebaEstres {

    public static void main(String[] args) {
        int rondas = args.length > 0 ? Integer.parseInt(args[0]) : 25;
        probar("centralizado", n -> n.centralizado, rondas);
        probar("ricart", n -> n.ricart, rondas);
        probar("token", n -> n.tokenRing, rondas);
        System.exit(0);
    }

    private static void probar(String nombre, Function<NodoDePrueba, ExclusionMutua> algoritmo, int rondas) {
        int violaciones = 0;
        int incompletas = 0;
        try (RedDePrueba red = new RedDePrueba(false, 1, 2, 3, 4)) {
            RedDePrueba.esperar(2500);
            red.ids().forEach(id -> red.nodo(id).tokenRing.iniciar());
            RedDePrueba.esperar(300);
            red.configurarRedDeTodos(20, 100);
            for (int ronda = 0; ronda < rondas; ronda++) {
                red.reiniciarContadoresTramo();
                red.todosPidenElTramo(algoritmo, 200);
                RedDePrueba.esperar(5000);
                if (red.maximoDentro() > 1) {
                    violaciones++;
                }
                if (red.entradas() < 4) {
                    incompletas++;
                }
            }
        }
        System.out.println(nombre + ": " + rondas + " rondas con 20 % de pérdida, violaciones=" + violaciones
                + ", rondas sin terminar en 5 s=" + incompletas);
    }
}
