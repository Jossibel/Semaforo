package ec.edu.unl.semaforos.comunicacion;

import ec.edu.unl.semaforos.nodo.Nodo;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.stereotype.Component;

@Component
public class ReceptorMensajes {

    private final Nodo nodo;

    public ReceptorMensajes(Nodo nodo) {
        this.nodo = nodo;
    }

    @RabbitListener(queues = "#{colaNodo.name}")
    public void recibir(Mensaje mensaje) {
        nodo.procesar(mensaje);
    }
}
