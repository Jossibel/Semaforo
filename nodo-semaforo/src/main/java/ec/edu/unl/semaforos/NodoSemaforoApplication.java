package ec.edu.unl.semaforos;

import ec.edu.unl.semaforos.algoritmos.reloj.RelojLamport;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;

@SpringBootApplication
public class NodoSemaforoApplication {

    public static void main(String[] args) {
        SpringApplication.run(NodoSemaforoApplication.class, args);
    }

    @Bean
    public RelojLamport relojLamport() {
        return new RelojLamport();
    }
}
