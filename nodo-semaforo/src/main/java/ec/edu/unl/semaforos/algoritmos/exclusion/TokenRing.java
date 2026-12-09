package ec.edu.unl.semaforos.algoritmos.exclusion;

import ec.edu.unl.semaforos.algoritmos.anillo.AnilloLogico;
import ec.edu.unl.semaforos.comunicacion.Mensaje;
import ec.edu.unl.semaforos.comunicacion.TipoMensaje;

import java.util.Map;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

/**
 * Exclusión mutua con anillo de token. El token da vueltas por el anillo lógico.
 * Solo el nodo que tiene el token puede usar el tramo; si no lo necesita, lo pasa al siguiente.
 * Si el sucesor está caído, AnilloLogico lo salta.
 * Si el nodo que tenía el token se cae, el token se pierde: el coordinador lo detecta porque
 * no lo ve pasar en mucho tiempo y genera uno nuevo con un número de generación mayor.
 * El token lleva un número de pase que sube en cada salto. Cada nodo recuerda el pase más alto que vio
 * o envió y descarta un token de una generación vieja, uno con un pase que ya conoce o un segundo token
 * cuando ya tiene uno. Así, si por la pérdida de un ACK se llega a duplicar el token, la copia
 * atrasada se elimina en el siguiente nodo que ya vio pasar la otra.
 */
public class TokenRing implements ExclusionMutua {

    private final int miId;
    private final AnilloLogico anillo;
    private final ScheduledExecutorService planificador;
    private final Consumer<String> registro;
    private final long retencionMs;
    private final long limiteSinTokenMs;

    private boolean tengoToken = false;
    private boolean quiero = false;
    private boolean dentro = false;
    private Runnable alEntrar;
    private long vuelta = 0;
    private long generacion = 0;
    private long pase = 0;
    private boolean iniciado = false;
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

    /** El primer nodo del anillo crea el token al arrancar. */
    public synchronized void iniciar() {
        iniciado = true;
        ultimaVezVisto = System.currentTimeMillis();
        if (miId == anillo.primero()) {
            registro.accept("Token Ring: creo el token inicial");
            generacion = 1;
            pase = 0;
            recibirToken(0);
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
        long gen = m.numero("generacion");
        long paseRecibido = m.numero("pase");
        if (gen < generacion || (gen == generacion && (tengoToken || paseRecibido <= pase))) {
            registro.accept("Token Ring: descarto un token repetido o viejo (generación " + gen + " pase "
                    + paseRecibido + "; conozco generación " + generacion + " pase " + pase + ")");
            return;
        }
        generacion = gen;
        pase = paseRecibido;
        iniciado = true;
        recibirToken(m.numero("vuelta"));
    }

    private void recibirToken(long vueltaRecibida) {
        tengoToken = true;
        ultimaVezVisto = System.currentTimeMillis();
        vuelta = miId == anillo.primero() ? vueltaRecibida + 1 : vueltaRecibida;
        if (quiero) {
            entrar();
        } else {
            planificador.schedule(this::pasarTokenSiNoLoUso, retencionMs, TimeUnit.MILLISECONDS);
        }
    }

    private void entrar() {
        quiero = false;
        dentro = true;
        registro.accept("Token Ring: tengo el token (vuelta " + vuelta + "), entro al tramo");
        Runnable r = alEntrar;
        alEntrar = null;
        if (r != null) {
            planificador.execute(r);
        }
    }

    private synchronized void pasarTokenSiNoLoUso() {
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
        anillo.enviarAlSiguiente(TipoMensaje.TOKEN, Map.of("vuelta", vuelta, "generacion", generacion, "pase", pase),
                () -> {
            // nadie más vivo en el anillo: me quedo con el token
            synchronized (this) {
                recibirToken(vuelta);
            }
        });
    }

    /** Lo llama periódicamente el coordinador para detectar la pérdida del token. */
    public synchronized void revisarPerdida() {
        long sinToken = System.currentTimeMillis() - ultimaVezVisto;
        if (iniciado && !tengoToken && sinToken > limiteSinTokenMs) {
            generacion++;
            pase = 0;
            registro.accept("Token Ring: hace " + sinToken + " ms que el token no pasa por aquí, lo doy por perdido"
                    + " y genero uno nuevo (generación " + generacion + ")");
            recibirToken(vuelta);
        }
    }

    public synchronized boolean tieneToken() {
        return tengoToken;
    }
}
