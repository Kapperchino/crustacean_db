use std::ops::Index;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(usize)]
pub enum Knob {
    SecureConnection,
    ConnectTries,
    ConnectTimeout,
    MaxConnectionLife,
    RequestTries,
    RequestTimeoutMin,
    RequestsPerSecond,
    ListRequestsPerSecond,
    WriteRequestsPerSecond,
    ReadRequestsPerSecond,
    DeleteRequestsPerSecond,
    ConcurrentRequests,
    MultipartMaxPartSize,
    MultipartMinPartSize,
    ConcurrentUploads,
    ConcurrentLists,
    ConcurrentReadsPerFile,
    ConcurrentWritesPerFile,
    EnableReadCache,
    ReadBlockSize,
    ReadAheadBlocks,
    ReadCacheBlocksPerFile,
    MaxSendBytesPerSecond,
    MaxRecvBytesPerSecond,
    SdkAuth,
    GlobalConnectionPool,
    MaxDelayRetryableError,
    MaxDelayConnectionFailed,
}

struct Naming {
    knob: Knob,
    names: &'static [&'static str],
    told: &'static str,
}

macro_rules! namings {
    ($($knob:ident: $long:literal | $short:literal $(| $other:literal)* => $told:literal),* $(,)?) => {
        [$(Naming { knob: Knob::$knob, names: &[$long, $short $(, $other)*], told: $told }),*]
    };
}

const KNOBS: usize = 28;
const NAMINGS: [Naming; KNOBS] = namings! {
    SecureConnection: "secure_connection" | "sc" => "sc",
    ConnectTries: "connect_tries" | "ct" => "ct",
    ConnectTimeout: "connect_timeout" | "cto" => "cto",
    MaxConnectionLife: "max_connection_life" | "mcl" => "mcl",
    RequestTries: "request_tries" | "rt" => "rt",
    RequestTimeoutMin: "request_timeout_min" | "rtom" | "request_timeout" | "rto" => "rto",
    RequestsPerSecond: "requests_per_second" | "rps" => "rps",
    ListRequestsPerSecond: "list_requests_per_second" | "lrps" => "lrps",
    WriteRequestsPerSecond: "write_requests_per_second" | "wrps" => "wrps",
    ReadRequestsPerSecond: "read_requests_per_second" | "rrps" => "rrps",
    DeleteRequestsPerSecond: "delete_requests_per_second" | "drps" => "drps",
    ConcurrentRequests: "concurrent_requests" | "cr" => "cr",
    MultipartMaxPartSize: "multipart_max_part_size" | "maxps" => "maxps",
    MultipartMinPartSize: "multipart_min_part_size" | "minps" => "minps",
    ConcurrentUploads: "concurrent_uploads" | "cu" => "cu",
    ConcurrentLists: "concurrent_lists" | "cl" => "cl",
    ConcurrentReadsPerFile: "concurrent_reads_per_file" | "crpf" => "crpf",
    ConcurrentWritesPerFile: "concurrent_writes_per_file" | "cwpf" => "cwpf",
    EnableReadCache: "enable_read_cache" | "erc" => "erc",
    ReadBlockSize: "read_block_size" | "rbs" => "rbs",
    ReadAheadBlocks: "read_ahead_blocks" | "rab" => "rab",
    ReadCacheBlocksPerFile: "read_cache_blocks_per_file" | "rcb" => "rcb",
    MaxSendBytesPerSecond: "max_send_bytes_per_second" | "sbps" => "sbps",
    MaxRecvBytesPerSecond: "max_recv_bytes_per_second" | "rbps" => "rbps",
    SdkAuth: "sdk_auth" | "sa" => "sa",
    GlobalConnectionPool: "global_connection_pool" | "gcp" => "gcp",
    MaxDelayRetryableError: "max_delay_retryable_error" | "dre" => "dre",
    MaxDelayConnectionFailed: "max_delay_connection_failed" | "dcf" => "dcf",
};

impl Knob {
    pub fn named(name: &str) -> Option<Self> {
        NAMINGS
            .iter()
            .find(|naming| naming.names.contains(&name))
            .map(|naming| naming.knob)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(C)]
pub struct BlobKnobs(pub [i32; KNOBS]);

impl Index<Knob> for BlobKnobs {
    type Output = i32;

    fn index(&self, knob: Knob) -> &i32 {
        &self.0[knob as usize]
    }
}

impl BlobKnobs {
    pub fn with(mut self, knob: Knob, value: i32) -> Self {
        self.0[knob as usize] = value;
        self
    }

    pub fn is_secure(&self) -> bool {
        self[Knob::SecureConnection] == 1
    }

    pub fn deviations(&self, defaults: &Self) -> Vec<String> {
        NAMINGS
            .iter()
            .filter(|naming| self[naming.knob] != defaults[naming.knob])
            .map(|naming| format!("{}={}", naming.told, self[naming.knob]))
            .collect()
    }
}
