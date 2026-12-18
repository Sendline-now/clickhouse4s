package clickhouse4s.benchmarks.clients;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

public final class ClientV2Event {
    private final long id;
    private final Instant at;
    private final String site;
    private final String path;
    private final String referrer;
    private final UUID visitor;
    private final String device;
    private final int duration;
    private final BigDecimal revenue;
    private final boolean bounced;
    private final List<Object> location;
    private final List<String> tags;

    public ClientV2Event(long id, Instant at, String site, String path, String referrer, UUID visitor, String device, int duration,
                         BigDecimal revenue, boolean bounced, List<Object> location, List<String> tags) {
        this.id = id;
        this.at = at;
        this.site = site;
        this.path = path;
        this.referrer = referrer;
        this.visitor = visitor;
        this.device = device;
        this.duration = duration;
        this.revenue = revenue;
        this.bounced = bounced;
        this.location = location;
        this.tags = tags;
    }

    public long getId() { return id; }
    public Instant getAt() { return at; }
    public String getSite() { return site; }
    public String getPath() { return path; }
    public String getReferrer() { return referrer; }
    public UUID getVisitor() { return visitor; }
    public String getDevice() { return device; }
    public int getDuration() { return duration; }
    public BigDecimal getRevenue() { return revenue; }
    public boolean isBounced() { return bounced; }
    public List<Object> getLocation() { return location; }
    public List<String> getTags() { return tags; }
}
