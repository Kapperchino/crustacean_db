use crustacean_coordination::{
    generation::Generation,
    identity::Identity,
    leader::{Leader, Route},
    register::Register,
};
use crustacean_core::error::ErrorCode;
use crustacean_runtime::fault::Fault;
use crustacean_wire::{
    domain::Flag,
    interface::coordination::{LeaderInfo, Nomination, RegisterReadReply, UniqueGeneration},
    uid::Uid,
};

pub fn identity(Uid { first, second }: Uid) -> Identity {
    Identity { first, second }
}

pub fn uid(Identity { first, second }: Identity) -> Uid {
    Uid { first, second }
}

pub fn generation(UniqueGeneration { number, owner }: UniqueGeneration) -> Generation {
    Generation {
        number,
        owner: identity(owner),
    }
}

pub fn unique(Generation { number, owner }: Generation) -> UniqueGeneration {
    UniqueGeneration {
        number,
        owner: uid(owner),
    }
}

pub fn register(register: Register) -> RegisterReadReply {
    RegisterReadReply {
        value: register.value,
        written: unique(register.written),
        promised: unique(register.promised),
    }
}

pub fn known_register(reply: RegisterReadReply) -> Register {
    Register {
        value: reply.value,
        written: generation(reply.written),
        promised: generation(reply.promised),
    }
}

pub fn leader(info: LeaderInfo) -> Leader {
    Leader {
        change: identity(info.change_id),
        information: info.serialized_info,
        route: match info.forward {
            Flag::On => Route::Elsewhere,
            Flag::Off => Route::Here,
        },
    }
}

pub fn info(leader: Leader) -> LeaderInfo {
    LeaderInfo {
        change_id: uid(leader.change),
        serialized_info: leader.information,
        forward: match leader.route {
            Route::Elsewhere => Flag::On,
            Route::Here => Flag::Off,
        },
    }
}

pub fn nomination(leader: Option<Leader>) -> Nomination {
    Nomination {
        leader: leader.map(info),
    }
}

pub fn code(fault: Fault) -> ErrorCode {
    fault.code
}
