package foo.kafka.tx.consumer;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;

import java.util.function.Consumer;

import foo.kafka.tx.consumer.event.BirthEvent;

@SpringBootApplication
public class SbkCloudTxConsumerApplication {

    public static void main(String[] args) {
        SpringApplication.run(SbkCloudTxConsumerApplication.class, args);
    }

    @Bean
    public Consumer<BirthEvent> processBirthEvent() {
        return event -> {
            System.out.println("Received BirthEvent: " + event);
        };
    }

}
