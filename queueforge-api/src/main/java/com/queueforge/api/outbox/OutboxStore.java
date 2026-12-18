package com.queueforge.api.outbox;

import java.util.Optional;
import java.util.UUID;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

@Repository
public class OutboxStore {
    private final JdbcClient jdbc;

    public OutboxStore(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    // One autocommitted statement. The broker call must never hold a row lock.
    public Optional<ClaimedEvent> claim() {
        return jdbc.sql("""
                WITH candidate AS (
                    SELECT id FROM outbox_events
                    WHERE (status = 'PENDING' AND available_at <= now())
                       OR (status = 'CLAIMED' AND lease_until <= now())
                    ORDER BY available_at, id
                    LIMIT 1 FOR UPDATE SKIP LOCKED
                )
                UPDATE outbox_events e
                SET status = 'CLAIMED', lease_until = now() + interval '30 seconds',
                    claim_token = gen_random_uuid(), publish_attempts = publish_attempts + 1
                FROM candidate c WHERE e.id = c.id
                RETURNING e.id, e.job_id, e.event_type, e.payload, e.claim_token, e.publish_attempts
                """).query((rs, index) -> new ClaimedEvent(rs.getObject("id", UUID.class),
                        rs.getObject("job_id", UUID.class), rs.getString("event_type"), rs.getString("payload"),
                        rs.getObject("claim_token", UUID.class), rs.getInt("publish_attempts"))).optional();
    }

    public boolean published(ClaimedEvent event) {
        return jdbc.sql("""
                UPDATE outbox_events
                SET status = 'PUBLISHED', published_at = now(), lease_until = NULL,
                    claim_token = NULL, last_error = NULL
                WHERE id = ? AND claim_token = ? AND status = 'CLAIMED' AND lease_until > now()
                """).params(event.id(), event.claimToken()).update() == 1;
    }

    public boolean retry(ClaimedEvent event, String reason) {
        int seconds = Math.min(60, 1 << Math.min(6, event.publishAttempts() - 1));
        return jdbc.sql("""
                UPDATE outbox_events
                SET status = 'PENDING', available_at = now() + make_interval(secs => ?),
                    lease_until = NULL, claim_token = NULL, last_error = ?
                WHERE id = ? AND claim_token = ? AND status = 'CLAIMED' AND lease_until > now()
                """).params(seconds, reason, event.id(), event.claimToken()).update() == 1;
    }
}
