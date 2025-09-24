package foo.kafka.tx.consumer.service;

import foo.kafka.tx.consumer.event.BirthEvent;
import jakarta.persistence.EntityManager;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.Message;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

@Slf4j
@RequiredArgsConstructor
@Service
public class Processor {
    private final EntityManager entityManager;
    private final EventMapper eventMapper;



    @Transactional(propagation = Propagation.REQUIRES_NEW, rollbackFor = Exception.class)
    public void process(Message<BirthEvent> event) {
        String topic = (String) event.getHeaders().get(KafkaHeaders.RECEIVED_TOPIC);
        Integer partition = (Integer) event.getHeaders().get(KafkaHeaders.RECEIVED_PARTITION);
        Long offset = (Long) event.getHeaders().get(KafkaHeaders.OFFSET);
        log.debug("[TX] Starting transaction for event: {} (topic={}, partition={}, offset={})", event, topic, partition, offset);
        var entity = eventMapper.eventToEntity(event.getPayload());
        entityManager.persist(entity);

        TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
            @Override
            public void afterCompletion(int status) {
                switch (status) {
                    case STATUS_COMMITTED -> log.info("[TX] Transaction committed for event: {} stored as {} (topic={}, partition={}, offset={})", event, entity, topic, partition, offset);
                    case STATUS_ROLLED_BACK -> log.error("[TX] Transaction rolled back for event: {} (topic={}, partition={}, offset={})", event, topic, partition, offset);
                    default -> log.warn("[TX] Transaction status unknown for event: {} (topic={}, partition={}, offset={})", event, topic, partition, offset);
                }
            }
        });
    }
}
