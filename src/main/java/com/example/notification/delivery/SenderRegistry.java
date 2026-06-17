package com.example.notification.delivery;

import com.example.notification.model.Channel;
import jakarta.annotation.PostConstruct;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

import java.util.EnumMap;
import java.util.Map;

/**
 * Registry that maps each Channel enum to its NotificationSender implementation.
 *
 * DESIGN PATTERN: Strategy Registry
 *
 * Instead of if/else chains in the workers:
 *   if (channel == EMAIL) emailSender.send(job);
 *   else if (channel == SMS) smsSender.send(job);
 *   else if ...
 *
 * We use a Map<Channel, NotificationSender>:
 *   registry.getSender(channel).send(job);
 *
 * BENEFIT — Open/Closed Principle:
 * Adding WhatsApp channel requires:
 * 1. Add WHATSAPP to Channel enum.
 * 2. Create WhatsAppSender implements NotificationSender.
 * 3. Add one line to the register() method below.
 * ZERO changes to existing workers or the fanout engine.
 *
 * @PostConstruct ensures the registry is populated when Spring
 * finishes constructing this bean — before any workers start.
 */
@Component
@RequiredArgsConstructor
@Slf4j
public class SenderRegistry {

    // Spring injects each sender automatically via @RequiredArgsConstructor.
    private final EmailSender emailSender;
    private final SmsSender   smsSender;
    private final PushSender  pushSender;
    private final InAppSender inAppSender;

    // EnumMap is more efficient than HashMap for Enum keys.
    private final Map<Channel, NotificationSender> registry = new EnumMap<>(Channel.class);

    /**
     * Populates the registry after Spring injects all dependencies.
     * Called automatically by Spring before any request is processed.
     */
    @PostConstruct
    public void register() {
        registry.put(Channel.EMAIL,  emailSender);
        registry.put(Channel.SMS,    smsSender);
        registry.put(Channel.PUSH,   pushSender);
        registry.put(Channel.IN_APP, inAppSender);

        log.info("SenderRegistry initialized with {} channels: {}",
                registry.size(), registry.keySet());
    }

    /**
     * Returns the sender for the given channel.
     *
     * @param channel The delivery channel.
     * @return The sender implementation for this channel.
     * @throws IllegalArgumentException if no sender is registered for the channel.
     *         This should never happen in production — it means a Channel enum value
     *         was added without registering a sender.
     */
    public NotificationSender getSender(Channel channel) {
        NotificationSender sender = registry.get(channel);
        if (sender == null) {
            throw new IllegalArgumentException(
                    "No sender registered for channel: " + channel +
                    ". Add the sender to SenderRegistry.register()."
            );
        }
        return sender;
    }
}
