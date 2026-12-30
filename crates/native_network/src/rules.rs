use crustacean_knobs::{book::Knobs, table};
use crustacean_transport::station::Rules;

const SHORTEST_NOTICE: f64 = 1.0;

#[derive(Clone, Copy, Debug)]
pub struct HandshakeRules {
    pub helpers: usize,
    pub strikes: i64,
    pub memory: f64,
}

#[derive(Clone, Copy, Debug)]
pub struct SecurityRules {
    pub calling: HandshakeRules,
    pub answering: HandshakeRules,
    pub handshakes: i64,
    pub patience: f64,
}

#[derive(Clone, Copy, Debug)]
pub struct NameRules {
    pub first_pause: f64,
    pub longest_pause: f64,
}

#[derive(Clone, Copy, Debug)]
pub struct NetworkRules {
    pub transport: Rules,
    pub security: SecurityRules,
    pub names: NameRules,
    pub accuracy: f64,
}

fn size(number: i64) -> usize {
    number.try_into().unwrap_or_default()
}

fn transport(knobs: &Knobs) -> Rules {
    Rules {
        shortest_coalescing: knobs.get(&table::MIN_COALESCE_DELAY),
        longest_coalescing: knobs.get(&table::MAX_COALESCE_DELAY),
        monitor_interval: knobs.get(&table::CONNECTION_MONITOR_LOOP_TIME),
        monitor_timeout: knobs.get(&table::CONNECTION_MONITOR_TIMEOUT),
        idle_timeout: knobs.get(&table::CONNECTION_MONITOR_IDLE_TIMEOUT),
        incoming_idle_factor: knobs.get(&table::CONNECTION_MONITOR_INCOMING_IDLE_MULTIPLIER),
        unreferenced_delay: knobs.get(&table::CONNECTION_MONITOR_UNREFERENCED_CLOSE_DELAY),
        rejection_delay: knobs.get(&table::CONNECTION_REJECTED_MESSAGE_DELAY),
        connection_id_timeout: knobs.get(&table::CONNECTION_ID_TIMEOUT),
        cleanup_delay: knobs.get(&table::CONNECTION_CLEANUP_DELAY),
        first_reconnection: knobs.get(&table::INITIAL_RECONNECTION_TIME),
        longest_reconnection: knobs.get(&table::MAX_RECONNECTION_TIME),
        reconnection_growth: knobs.get(&table::RECONNECTION_TIME_GROWTH_RATE),
        reconnection_reset: knobs.get(&table::RECONNECTION_RESET_TIME),
        always_accept_delay: knobs.get(&table::ALWAYS_ACCEPT_DELAY),
        incompatible_delay: knobs.get(&table::INCOMPATIBLE_PEER_DELAY_BEFORE_LOGGING),
        ping_logging_interval: knobs.get(&table::PING_LOGGING_INTERVAL),
        server_request_interval: knobs.get(&table::SERVER_REQUEST_INTERVAL),
        failure_detection_delay: knobs.get(&table::FAILURE_DETECTION_DELAY) as f64,
        crowding_reset_delay: knobs.get(&table::TOO_MANY_CONNECTIONS_CLOSED_RESET_DELAY),
        crowding_timeout: knobs.get(&table::TOO_MANY_CONNECTIONS_CLOSED_TIMEOUT) as f64,
        unavailable_timeout: knobs.get(&table::PEER_UNAVAILABLE_FOR_LONG_TIME_TIMEOUT) as f64,
        history_interval: knobs.get(&table::LOG_CONNECTION_INTERVAL_SECS) as f64,
        shortest_notice: SHORTEST_NOTICE,
        parting_memory: knobs.get(&table::HEALTH_MONITOR_CLIENT_REQUEST_INTERVAL_SECS) as f64,
        accept_batch: knobs.get(&table::ACCEPT_BATCH_SIZE),
        largest_packet: knobs.get(&table::PACKET_LIMIT),
        warned_packet: knobs.get(&table::PACKET_WARNING),
        largest_send: knobs.get(&table::MAX_PACKET_SEND_BYTES),
        smallest_buffer: knobs.get(&table::MIN_PACKET_BUFFER_BYTES),
        smallest_room: knobs.get(&table::MIN_PACKET_BUFFER_FREE_BYTES),
        most_partings: knobs.get(&table::HEALTH_MONITOR_CONNECTION_MAX_CLOSED),
        marks_unstable: knobs
            .get(&table::HEALTH_MONITOR_MARK_FAILED_UNSTABLE_CONNECTIONS)
            .into(),
        logs_history: knobs.get(&table::LOG_CONNECTION_ATTEMPTS_ENABLED).into(),
    }
}

impl From<&Knobs> for SecurityRules {
    fn from(knobs: &Knobs) -> Self {
        Self {
            calling: HandshakeRules {
                helpers: size(knobs.get(&table::TLS_CLIENT_HANDSHAKE_THREADS)),
                strikes: knobs.get(&table::TLS_CLIENT_CONNECTION_THROTTLE_ATTEMPTS),
                memory: knobs.get(&table::TLS_CLIENT_CONNECTION_THROTTLE_TIMEOUT),
            },
            answering: HandshakeRules {
                helpers: size(knobs.get(&table::TLS_SERVER_HANDSHAKE_THREADS)),
                strikes: knobs.get(&table::TLS_SERVER_CONNECTION_THROTTLE_ATTEMPTS),
                memory: knobs.get(&table::TLS_SERVER_CONNECTION_THROTTLE_TIMEOUT),
            },
            handshakes: knobs.get(&table::TLS_HANDSHAKE_LIMIT),
            patience: knobs.get(&table::CONNECTION_MONITOR_TIMEOUT),
        }
    }
}

impl From<&Knobs> for NetworkRules {
    fn from(knobs: &Knobs) -> Self {
        Self {
            transport: transport(knobs),
            security: knobs.into(),
            names: NameRules {
                first_pause: knobs.get(&table::HOSTNAME_RECONNECT_INIT_INTERVAL),
                longest_pause: knobs.get(&table::HOSTNAME_RECONNECT_MAX_INTERVAL),
            },
            accuracy: knobs.get(&table::PING_SKETCH_ACCURACY),
        }
    }
}
