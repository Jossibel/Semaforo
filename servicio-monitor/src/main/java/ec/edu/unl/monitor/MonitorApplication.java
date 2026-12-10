package ec.edu.unl.monitor;

import org.springframework.amqp.core.Binding;
import org.springframework.amqp.core.BindingBuilder;
import org.springframework.amqp.core.Queue;
import org.springframework.amqp.core.TopicExchange;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;

/**
 * Servicio de monitoreo. Su cola está unida al exchange "semaforos" con la clave "#",
 * así recibe una copia de todos los mensajes que se envían los nodos (directos y de difusión).
 */
@SpringBootApplication
public class MonitorApplication {

    public static final String EXCHANGE = "semaforos";

    public static void main(String[] args) {
        SpringApplication.run(MonitorApplication.class, args);
    }

    @Bean
    public TopicExchange exchangeSemaforos() {
        return new TopicExchange(EXCHANGE, true, false);
    }

    @Bean
    public Queue colaMonitor() {
        return new Queue("cola.monitor", false, false, true);
    }

    @Bean
    public Binding enlaceMonitor(Queue colaMonitor, TopicExchange exchangeSemaforos) {
        return BindingBuilder.bind(colaMonitor).to(exchangeSemaforos).with("#");
    }
}
