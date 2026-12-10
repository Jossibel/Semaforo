package ec.edu.unl.semaforos.algoritmos.exclusion;

import ec.edu.unl.semaforos.algoritmos.anillo.AnilloLogico;
import ec.edu.unl.semaforos.comunicacion.Mensaje;
import ec.edu.unl.semaforos.comunicacion.TipoMensaje;

import java.util.Map;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

/**
 * Exclusión mutua con anillo de token.
 * 1. El token da vueltas por el anillo lógico. Solo el nodo que lo tiene puede usar el tramo.
 * 2. Si el nodo no necesita el tramo, se queda el token un momento y lo pasa al siguiente.
 * 3. Si el sucesor está caído, AnilloLogico lo salta.
 *
 * Fallos:
 * - Token perdido: si el nodo que lo tenía se cae, el coordinador nota que el token no pasa por él
 *   hace mucho tiempo y crea uno nuevo.
 * - Token repetido: el token lleva un número de pase que sube en cada salto. Cada nodo recuerda el
 *   pase más alto que conoce y descarta un token con un pase igual o menor (es una copia vieja).
 * - Un token nuevo (el inicial o el que reemplaza a uno perdido) empieza con la hora actual en milisegundos
 *   como pase. Ese número siempre es mayor que el pase de cualquier token anterior.
 */
public class TokenRing implements ExclusionMutua {

    private final int miId;
    private final AnilloLogico anillo;
    private final ScheduledExecutorService planificador;
    private final Consumer<String> registro;
    private final long retencionMs;
    private final long limiteSinTokenMs;

    private boolean iniciado = false;
    private boolean tengoToken = false;
    private boolean quiero = false;
    private boolean dentro = false;
    private Runnable alEntrar;
    private long pase = 0;
    private long ultimaVezVisto = System.currentTimeMillis();

    public TokenRing(int miId, AnilloLogico anillo, ScheduledExecutorService planificador,
                     Consumer<String> registro, long retencionMs, long limiteSinTokenMs) {
        this.miId = miId;
        this.anillo = anillo;
        this.planificador = planificador;
        this.registro = registro;
        this.retencionMs = retencionMs;
        this.limiteSinTokenMs = limiteSinTokenMs;
    }

    @Override
    public String nombre() {
        return "token";
    }

    /** Al arrancar, el primer nodo del anillo crea el token. */
    public synchronized void iniciar() {
        iniciado = true;
        ultimaVezVisto = System.currentTimeMillis();
        if (miId == anillo.primero()) {
            registro.accept("Token Ring: creo el token inicial");
            pase = System.currentTimeMillis();
            recibirToken();
        }
    }

    @Override
    public synchronized void solicitar(Runnable alEntrar) {
        this.alEntrar = alEntrar;
        quiero = true;
        registro.accept("Token Ring: quiero el tramo, espero el token");
        if (tengoToken && !dentro) {
            entrar();
        }
    }

    @Override
    public synchronized void liberar() {
        dentro = false;
        pasarToken();
    }

    @Override
    public synchronized void recibir(Mensaje m) {
        if (m.tipo() != TipoMensaje.TOKEN) {
            return;
        }
        long paseRecibido = m.numero("pase");
        if (tengoToken || paseRecibido <= pase) {
            registro.accept("Token Ring: descarto una copia vieja del token (pase " + paseRecibido
                    + ", yo conozco el pase " + pase + ")");
            return;
        }
        pase = paseRecibido;
        iniciado = true;
        recibirToken();
    }

    private void recibirToken() {
        tengoToken = true;
        ultimaVezVisto = System.currentTimeMillis();
        if (quiero) {
            entrar();
        } else {
            planificador.schedule(this::pasarSiNoLoUso, retencionMs, TimeUnit.MILLISECONDS);
        }
    }

    private void entrar() {
        quiero = false;
        dentro = true;
        registro.accept("Token Ring: tengo el token (pase " + pase + "), entro al tramo");
        Runnable r = alEntrar;
        alEntrar = null;
        if (r != null) {
            planificador.execute(r);
        }
    }

    private synchronized void pasarSiNoLoUso() {
        if (tengoToken && !dentro && !quiero) {
            pasarToken();
        }
    }

    private void pasarToken() {
        if (!tengoToken) {
            return;
        }
        tengoToken = false;
        pase++;
        anillo.enviarAlSiguiente(TipoMensaje.TOKEN, Map.of("pase", pase), this::nadieMasVivo);
    }

    /** Dio la vuelta y ningún otro nodo confirmó: me quedo con el token. */
    private synchronized void nadieMasVivo() {
        recibirToken();
    }

    /** El coordinador lo llama cada 5 s para saber si el token se perdió. */
    public synchronized void revisarPerdida() {
        long sinToken = System.currentTimeMillis() - ultimaVezVisto;
        if (iniciado && !tengoToken && sinToken > limiteSinTokenMs) {
            pase = System.currentTimeMillis();
            registro.accept("Token Ring: el token no pasa por aquí hace " + sinToken
                    + " ms, lo doy por perdido y creo uno nuevo");
            recibirToken();
        }
    }

    public synchronized boolean tieneToken() {
        return tengoToken;
    }
}
