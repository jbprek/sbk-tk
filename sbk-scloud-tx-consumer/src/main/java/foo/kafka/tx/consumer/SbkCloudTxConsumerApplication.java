package foo.kafka.tx.consumer;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;

import java.util.function.Consumer;

import foo.kafka.tx.consumer.event.BirthEvent;
import foo.kafka.tx.consumer.service.Processor;
import org.springframework.messaging.Message;

@SpringBootApplication
public class SbkCloudTxConsumerApplication {

    public static void main(String[] args) {
        SpringApplication.run(SbkCloudTxConsumerApplication.class, args);
    }

    @Bean
    public Consumer<Message<BirthEvent>> processBirthEvent(Processor processor) {
        return processor::process;
    }

}
