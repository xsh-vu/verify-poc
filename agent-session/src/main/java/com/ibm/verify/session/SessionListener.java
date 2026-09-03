package com.ibm.verify.session;

import java.util.Date;

/**
 * SessionListener — the follow-up-action hook fired when an agent instance is
 * detected offline (crash / lost connection). The MongoDB equivalent of reacting
 * to a ZooKeeper session-expiry / NodeDeleted event.
 *
 * The library handles detection; the application supplies the reaction by
 * implementing this single method — e.g. move the agent-type's tasks to another
 * site/region, page on-call, or update routing config. {@link SessionMonitor}
 * calls it once per detected dead session, on the monitor thread, isolated so a
 * throwing handler cannot stop detection of other losses.
 */
@FunctionalInterface
public interface SessionListener {

    /** Invoked once when a session's heartbeat has lapsed past the lease. */
    void onSessionExpired(ExpiredSession session);

    /** Immutable snapshot of the lost session plus context for the handler. */
    final class ExpiredSession {
        public final String sessionId;
        public final String agentId;
        public final String agentType;
        public final String site;
        public final Date   lastHeartbeat;
        public final long   millisSinceHeartbeat;
        /** Instances of this agentType still ALIVE after this loss. */
        public final long   remainingAliveOfType;

        public ExpiredSession(String sessionId, String agentId, String agentType, String site,
                              Date lastHeartbeat, long millisSinceHeartbeat, long remainingAliveOfType) {
            this.sessionId            = sessionId;
            this.agentId              = agentId;
            this.agentType            = agentType;
            this.site                 = site;
            this.lastHeartbeat        = lastHeartbeat;
            this.millisSinceHeartbeat = millisSinceHeartbeat;
            this.remainingAliveOfType = remainingAliveOfType;
        }

        /** True when no live instances of this agentType remain — the trigger for a
         *  site/region failover of that agent's work. */
        public boolean allInstancesDown() { return remainingAliveOfType == 0; }
    }
}
