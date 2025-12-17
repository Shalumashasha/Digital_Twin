//working final

package com.eminds.functions;

import org.apache.flink.api.common.functions.FilterFunction;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class NodeFilterFunction implements FilterFunction<String> {
    private static final Logger LOG = LoggerFactory.getLogger(NodeFilterFunction.class);
    private static final ObjectMapper mapper = new ObjectMapper();
    private final String nodeId;

    // Counter for monitoring
    private transient long acceptedCount = 0;
    private transient long rejectedCount = 0;
    private transient long errorCount = 0;

    public NodeFilterFunction(String nodeId) {
        if (nodeId == null || nodeId.trim().isEmpty()) {
            throw new IllegalArgumentException("Node ID cannot be null or empty");
        }
        this.nodeId = nodeId.trim();
        LOG.info("✅ Initialized NodeFilterFunction for node: {}", this.nodeId);
    }

    @Override
    public boolean filter(String value) throws Exception {
        LOG.info("🔍 NODEFILTER - Checking message length: {} chars",
                value != null ? value.length() : 0);

        if (value == null || value.trim().isEmpty()) {
            errorCount++;
            LOG.warn("❌ NODEFILTER - Received null or empty message");
            return false;
        }

        try {
            JsonNode node = mapper.readTree(value);
            JsonNode assetIdNode = node.get("asset_id");

            if (assetIdNode == null || !assetIdNode.isTextual()) {
                rejectedCount++;
                LOG.warn("❌ NODEFILTER - Missing or invalid asset_id in message");
                LOG.warn("   Available fields: {}", node.fieldNames());
                return false;
            }

            String assetId = assetIdNode.asText().trim();
            boolean matches = nodeId.equals(assetId);

            if (matches) {
                acceptedCount++;
                LOG.info("✅ NODEFILTER - ACCEPTED: asset_id='{}' matches nodeId='{}'", assetId, nodeId);
                LOG.debug("   Accepted message: {}", value);
            } else {
                rejectedCount++;
                LOG.info("❌ NODEFILTER - REJECTED: asset_id='{}' (expected: '{}')", assetId, nodeId);
                LOG.debug("   Rejected message: {}", value);
            }

            // Log statistics for debugging
            LOG.info("📊 NODEFILTER Stats - Accepted: {}, Rejected: {}, Errors: {}, Total: {}",
                    acceptedCount, rejectedCount, errorCount,
                    acceptedCount + rejectedCount + errorCount);

            return matches;
        } catch (Exception e) {
            errorCount++;
            LOG.warn("❌ NODEFILTER - Failed to parse JSON: {}", e.getMessage());
            LOG.warn("   Message (first 500 chars): {}",
                    value.length() > 500 ? value.substring(0, 500) + "..." : value);
            return false;
        }
    }

    /**
     * Get the node ID this filter is configured for
     */
    public String getNodeId() {
        return nodeId;
    }

    /**
     * Reset statistics counters
     */
    public void resetStatistics() {
        acceptedCount = 0;
        rejectedCount = 0;
        errorCount = 0;
    }

    /**
     * Get current statistics
     */
    public Statistics getStatistics() {
        return new Statistics(acceptedCount, rejectedCount, errorCount);
    }

    /**
     * Statistics holder class
     */
    public static class Statistics {
        private final long accepted;
        private final long rejected;
        private final long errors;

        public Statistics(long accepted, long rejected, long errors) {
            this.accepted = accepted;
            this.rejected = rejected;
            this.errors = errors;
        }

        public long getAccepted() { return accepted; }
        public long getRejected() { return rejected; }
        public long getErrors() { return errors; }
        public long getTotal() { return accepted + rejected + errors; }

        public double getAcceptanceRate() {
            long total = getTotal();
            return total > 0 ? (double) accepted / total * 100 : 0.0;
        }

        @Override
        public String toString() {
            return String.format("Statistics{accepted=%d, rejected=%d, errors=%d, total=%d, acceptanceRate=%.2f%%}",
                    accepted, rejected, errors, getTotal(), getAcceptanceRate());
        }
    }
}