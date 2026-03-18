package com.learn.apiservice.model;

public class UserActivityEvent {

    private String userId;
    private String action;
    private String timestamp;
    private String metadata;

    public UserActivityEvent() {}

    public UserActivityEvent(String userId, String action,
                             String timestamp, String metadata) {
        this.userId = userId;
        this.action = action;
        this.timestamp = timestamp;
        this.metadata = metadata;
    }

    public String getUserId() { return userId; }
    public void setUserId(String userId) { this.userId = userId; }

    public String getAction() { return action; }
    public void setAction(String action) { this.action = action; }

    public String getTimestamp() { return timestamp; }
    public void setTimestamp(String timestamp) { this.timestamp = timestamp; }

    public String getMetadata() { return metadata; }
    public void setMetadata(String metadata) { this.metadata = metadata; }

    @Override
    public String toString() {
        return "UserActivityEvent{" +
                "userId='" + userId + '\'' +
                ", action='" + action + '\'' +
                ", timestamp='" + timestamp + '\'' +
                ", metadata='" + metadata + '\'' +
                '}';
    }
}
