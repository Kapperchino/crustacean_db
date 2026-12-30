use std::{cell::RefCell, rc::Rc};

use crustacean_cipher::digest::check_value;
use crustacean_encryption::{
    inquiry::{ProxyRequest, UniqueId},
    key::{CheckValue, DomainId, Grant, KeyAddress},
    metadata::Metadata,
    proxy::{Lookup, Port, Tally},
};
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Operation},
    promise::Promised,
};
use crustacean_wire::uid::Uid;
use crustacean_worker::role::Role;
use futures::{FutureExt, TryFutureExt, future::try_join_all};

use crate::{
    counters::{Counters, Ledger},
    employment::refresh,
    key_proxy::{counter::Counter, errands::Errands},
    samples::LatencySample,
};

const TALLIES: [&std::ffi::CStr; 13] = [
    c"EKPCipherIdCacheMisses",
    c"EKPCipherIdCacheHits",
    c"EKPCipherDomainIdCacheMisses",
    c"EKPCipherDomainIdCacheHits",
    c"EKPCipherKeysRefreshed",
    c"EKPNumResponseWithErrors",
    c"EKPNumEncryptionKeyRefreshErrors",
    c"EKPBlobMetadataCacheHits",
    c"EKPBlobMetadataCacheMisses",
    c"EKPBlobMetadataRefreshed",
    c"EKPBlobMetadataRefreshErrors",
    c"KMSHealthCheckErrors",
    c"KMSHealthCheckRequests",
];

pub struct KeyDesk {
    counter: Counter,
    errands: Errands,
    tallies: Rc<Counters>,
    latencies: [Rc<LatencySample>; 3],
    companions: RefCell<Option<Operation<()>>>,
}

impl KeyDesk {
    pub fn open(counter: Counter, errands: Errands, service: Operation<()>) -> Self {
        let voice = counter.voice.clone();
        let (id, now) = (voice.id, voice.now());
        let tallies = Rc::new(Counters::named(&TALLIES));
        let latencies = [
            c"EKPKmsLookupByIdsReqLatency",
            c"EKPKmsLookupByDomainIdsReqLatency",
            c"EKPKmsBlobMetadataReqLatency",
        ]
        .map(|name| LatencySample::new(name, id, now));
        let ledger = Ledger {
            kind: c"EncryptKeyProxyMetrics",
            topic: "EncryptKeyProxyMetrics".into(),
            id,
        };
        let logs = latencies
            .iter()
            .map(|sample| sample.clone().log(voice.clone()).boxed_local());
        let mut companions = vec![
            refresh(voice.host.clone(), Role::EncryptKeyProxy, id).boxed_local(),
            service,
            tallies
                .clone()
                .log(voice.clone(), ledger, |event| event)
                .boxed_local(),
        ];
        companions.extend(logs);
        let companions = try_join_all(companions).map_ok(drop).boxed_local();
        Self {
            companions: RefCell::new(Some(companions)),
            counter,
            errands,
            tallies,
            latencies,
        }
    }
}

impl Port for KeyDesk {
    fn next_request(&self) -> Operation<ProxyRequest> {
        self.counter.next()
    }

    fn companions(&self) -> Operation<()> {
        let companions = self.companions.take();
        companions.unwrap_or_else(|| Promised::never().boxed_local())
    }

    fn known_keys(&self, wanted: &[KeyAddress], trace: Option<UniqueId>) -> Operation<Vec<Grant>> {
        self.errands.known_keys(wanted, trace)
    }

    fn latest_keys(&self, wanted: &[DomainId], trace: Option<UniqueId>) -> Operation<Vec<Grant>> {
        self.errands.latest_keys(wanted, trace)
    }

    fn metadata(&self, wanted: &[DomainId], trace: Option<UniqueId>) -> Operation<Vec<Metadata>> {
        self.errands.metadata(wanted, trace)
    }

    fn check_value(&self, secret: &[u8]) -> Result<CheckValue, Fault> {
        Ok(check_value(secret))
    }

    fn unique_id(&self) -> UniqueId {
        let id = Uid::random();
        UniqueId([id.first, id.second])
    }

    fn count(&self, tally: Tally, amount: usize) {
        let now = self.counter.voice.now();
        self.tallies.add(now, tally as usize, amount as i64);
    }

    fn time(&self, lookup: Lookup, seconds: f64) {
        self.latencies[lookup as usize].add(seconds);
    }
}
