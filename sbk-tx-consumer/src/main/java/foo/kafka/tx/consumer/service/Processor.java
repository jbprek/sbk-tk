package foo.kafka.tx.consumer.service;

import foo.kafka.tx.consumer.event.BirthEvent;
import jakarta.persistence.EntityManager;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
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

    @Transactional(transactionManager = "dbTM", propagation = Propagation.REQUIRES_NEW, rollbackFor = Exception.class)
    @KafkaListener(id = "${spring.kafka.consumer.group-id}", topics = "${spring.kafka.topic}")
    public void listen(BirthEvent event) {
        log.debug("[TX] Starting transaction for event: {}", event);
        var entity = eventMapper.eventToEntity(event);
        entityManager.persist(entity);

        TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
            @Override
            public void afterCompletion(int status) {
                switch (status) {
                    case STATUS_COMMITTED -> log.info("[TX] Transaction committed for event: {} stored as {} ", event, entity);
                    case STATUS_ROLLED_BACK -> log.error("[TX] Transaction rolled back for event: {}", event);
                    default -> log.warn("[TX] Transaction status unknown for event: {}", event);
                }
            }
        });
    }
}
