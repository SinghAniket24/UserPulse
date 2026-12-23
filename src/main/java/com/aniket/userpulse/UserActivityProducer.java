
package com.aniket.userpulse;

import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

@Service
public class UserActivityProducer {

    private final KafkaTemplate<String, UserActivityEvent> kafkaTemplate;

    public UserActivityProducer(
            KafkaTemplate<String, UserActivityEvent> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    public void sendEvent(UserActivityEvent event) {
        try {
            kafkaTemplate.send("user-activity", event.userId(), event)
                    .get(10, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new EventPublishException(e);
        } catch (ExecutionException | TimeoutException | RuntimeException e) {
            throw new EventPublishException(e);
        }
    }
}
