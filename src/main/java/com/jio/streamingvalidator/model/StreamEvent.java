package com.jio.streamingvalidator.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * Represents a raw streaming event coming from Kafka.
 * Example: a user watching content on JioTV, JioCinema, etc.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
@JsonIgnoreProperties(ignoreUnknown = true)
public class StreamEvent {

    /** Unique event ID */
    private String eventId;

    /** User's Jio subscriber ID */
    private String userId;

    /** Type of event: PLAY, PAUSE, STOP, BUFFER, SEEK, ERROR */
    private String eventType;

    /** Content ID being streamed */
    private String contentId;

    /** Content title */
    private String contentTitle;

    /** Platform: JIOCINEMA, JIOTV, JIOFIBER, JIOPHONE */
    private String platform;

    /** Device type: MOBILE, TV, DESKTOP, TABLET */
    private String deviceType;

    /** Unix timestamp of event (milliseconds) */
    private Long timestamp;

    /** Quality: 480p, 720p, 1080p, 4K */
    private String quality;

    /** Bitrate in kbps */
    private Integer bitrate;

    /** Current playback position in seconds */
    private Long playbackPosition;

    /** Session ID grouping related events */
    private String sessionId;

    /** Geographic region */
    private String region;
}
