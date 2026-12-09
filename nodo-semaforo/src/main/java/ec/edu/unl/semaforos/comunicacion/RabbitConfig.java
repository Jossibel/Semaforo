package ec.edu.unl.semaforos.comunicacion;

import org.springframework.amqp.core.Binding;
import org.springframework.amqp.core.BindingBuilder;
import org.springframework.amqp.core.Declarables;
import org.springframework.amqp.core.Queue;
import org.springframework.amqp.core.TopicExchange;
import org.springframework.amqp.support.converter.Jackson2JsonMessageConverter;
import org.springframework.amqp.support.converter.MessageConverter;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Cada nodo tiene su propia cola "cola.nodo.{id}" unida al exchange "semaforos" con dos claves:
 *  - "nodo.{id}" para los mensajes dirigidos solo a ese nodo
 *  - "todos" para los mensajes de difusión
 * Además tiene la cola "cola.trafico.{id}" para los datos del sensor. El sensor publica por MQTT en
 * "trafico/interseccion/{id}" y el plugin MQTT de RabbitMQ lo entrega en el exchange amq.topic
 * con la clave "trafico.interseccion.{id}".
 */
@Configuration
public class RabbitConfig {

    public static final String EXCHANGE = "semaforos";
    public static final String CLAVE_TODOS = "todos";

    @Bean
    public TopicExchange exchangeSemaforos() {
        return new TopicExchange(EXCHANGE, true, false);
    }

    @Bean
    public Queue colaNodo(@Value("${nodo.id}") int nodoId) {
        // no durable y autoDelete: si el contenedor se cae, su cola desaparece
        return new Queue("cola.nodo." + nodoId, false, false, true);
    }

    @Bean
    public Queue colaTrafico(@Value("${nodo.id}") int nodoId) {
        return new Queue("cola.trafico." + nodoId, false, false, true);
    }

    @Bean
    public Declarables enlaces(Queue colaNodo, Queue colaTrafico, TopicExchange exchangeSemaforos,
                               @Value("${nodo.id}") int nodoId) {
        return new Declarables(
                BindingBuilder.bind(colaNodo).to(exchangeSemaforos).with("nodo." + nodoId),
                BindingBuilder.bind(colaNodo).to(exchangeSemaforos).with(CLAVE_TODOS),
                new Binding(colaTrafico.getName(), Binding.DestinationType.QUEUE, "amq.topic",
                        "trafico.interseccion." + nodoId, null));
    }

    @Bean
    public MessageConverter convertidorJson() {
        return new Jackson2JsonMessageConverter();
    }
}
