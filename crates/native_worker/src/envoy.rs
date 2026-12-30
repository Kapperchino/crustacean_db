use std::ffi::CStr;

use crustacean_commit_proxy::{
    change::Change,
    outbox::{Assignment, Audience, Notice, Outbox},
    server::tag_key,
};
use crustacean_core::{error::ErrorCode, tag::Tag};
use crustacean_runtime::{event::Event, fault::Fault, host::Host};
use crustacean_wire::interface::{common::SpanContext, proxy::MutationRecord};

use crate::{
    key_ring::CipherOf,
    log_sets::LogSystem,
    outgoing::Outgoing,
    state_world::{described, range_of, spelled},
    voice::Voice,
};

pub struct Envoy<'a> {
    pub outgoing: &'a mut Outgoing<LogSystem>,
    pub voice: &'a Voice,
    pub span: &'a SpanContext,
    pub mutations: &'a [MutationRecord],
    pub cipher: Option<CipherOf>,
}

fn private_mutation(change: Change) -> Result<MutationRecord, ErrorCode> {
    match change {
        Change::Set { key, value } => Ok(MutationRecord::set(
            key.to_vec().into(),
            value.to_vec().into(),
        )),
        Change::Clear(interval) => Ok(MutationRecord::clear(&range_of(interval))),
        Change::InvertedClear { .. }
        | Change::Update { .. }
        | Change::StampKey { .. }
        | Change::Other { .. } => {
            Err(Fault::violated("private mutations set or clear whole keys").code)
        }
    }
}

fn first(audience: &Audience) -> String {
    let tag: Option<&Tag> = audience.iter().next();
    tag.map(Tag::to_string).unwrap_or_default()
}

impl Envoy<'_> {
    fn tell(&self, notice: Notice, audience: &Audience, private: &MutationRecord) {
        match notice {
            Notice::Silent | Notice::Privatized(_) | Notice::ServerKeys { .. } => {}
            Notice::Checkpoint {
                server,
                position,
                checkpoint,
            } => {
                let original = self.mutations.get(position).map(described);
                let sending = Event::info(c"SendingPrivateMutationCheckpoint")
                    .detail(c"Original", original.unwrap_or_default())
                    .detail(c"Privatized", described(private))
                    .detail(c"Server", server.abbreviated())
                    .detail(c"TagKey", spelled(&tag_key(server)))
                    .detail(c"Tag", first(audience))
                    .detail(c"Checkpoint", spelled(checkpoint));
                self.voice.report(sending);
            }
        }
    }

    fn write(&mut self, audience: &Audience, mutation: MutationRecord) -> Result<(), ErrorCode> {
        let written = match &self.cipher {
            Some(cipher) => cipher.sealed(mutation).map_err(|fault| fault.code)?,
            None => mutation,
        };
        self.outgoing.address(audience.iter().copied());
        self.outgoing.write_mutation(written);
        Ok(())
    }
}

impl Outbox for Envoy<'_> {
    fn open(&mut self) {
        self.outgoing.begin_transaction(self.span);
    }

    fn send(
        &mut self,
        notice: Notice,
        audience: &Audience,
        change: Change,
    ) -> Result<(), ErrorCode> {
        let private = private_mutation(change)?;
        self.tell(notice, audience, &private);
        self.write(audience, private)
    }

    fn send_cached_range(
        &mut self,
        audience: &Audience,
        begin: Assignment,
        end: Assignment,
    ) -> Result<(), ErrorCode> {
        [begin, end].into_iter().try_for_each(|assignment| {
            let Assignment { key, value } = assignment;
            let private = private_mutation(Change::Set { key, value })?;
            self.write(audience, private)
        })
    }

    fn send_protocol(
        &mut self,
        _kind: &'static CStr,
        audience: &Audience,
    ) -> Result<(), ErrorCode> {
        self.outgoing.address(audience.iter().copied());
        self.outgoing.write_protocol();
        Ok(())
    }
}
