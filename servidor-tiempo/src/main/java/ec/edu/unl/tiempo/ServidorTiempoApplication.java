package ec.edu.unl.tiempo;

import org.springframework.amqp.core.Binding;
import org.springframework.amqp.core.Queue;
import org.springframework.amqp.support.converter.Jackson2JsonMessageConverter;
import org.springframework.amqp.support.converter.MessageConverter;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;

/**
 * Servidor de tiempo del algoritmo de Cristian. Su cola "cola.tiempo" recibe lo que se envía
 * con la clave "nodo.100". La respuesta la arma ReceptorHora.
 */
@SpringBootApplication
public class ServidorTiempoApplication {

    static final String EXCHANGE = "semaforos";
    static final int MI_ID = 100;

    public static void main(String[] args) {
        SpringApplication.run(ServidorTiempoApplication.class, args);
    }

    @Bean
    public Queue colaTiempo() {
        return new Queue("cola.tiempo", false, false, true);
    }

    @Bean
    public Binding enlaceTiempo(Queue colaTiempo) {
        return new Binding(colaTiempo.getName(), Binding.DestinationType.QUEUE, EXCHANGE, "nodo." + MI_ID, null);
    }

    @Bean
    public org.springframework.amqp.core.TopicExchange exchangeSemaforos() {
        return new org.springframework.amqp.core.TopicExchange(EXCHANGE, true, false);
    }

    @Bean
    public MessageConverter convertidorJson() {
        return new Jackson2JsonMessageConverter();
    }
}
